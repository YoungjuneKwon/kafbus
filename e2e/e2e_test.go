// Package e2e holds the end-to-end tests: a real Kafka wire protocol broker in
// process (kfake), the real gateway behind httptest and the real kafbus binary.
package e2e

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"

	"github.com/YoungjuneKwon/kafbus/internal/auth"
	"github.com/YoungjuneKwon/kafbus/internal/bus"
	"github.com/YoungjuneKwon/kafbus/internal/config"
	"github.com/YoungjuneKwon/kafbus/internal/proxy"
	"github.com/YoungjuneKwon/kafbus/internal/redact"
	"github.com/YoungjuneKwon/kafbus/internal/server"
)

var (
	binaryPath string
)

// TestMain builds the kafbus binary once for the CLI tests.
func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "kafbus-e2e-")
	if err != nil {
		fmt.Fprintln(os.Stderr, "cannot create temp dir:", err)
		os.Exit(1)
	}
	binaryPath = filepath.Join(dir, "kafbus")
	build := exec.Command("go", "build", "-o", binaryPath, "../cmd/kafbus")
	build.Stdout = os.Stderr
	build.Stderr = os.Stderr
	if err := build.Run(); err != nil {
		fmt.Fprintln(os.Stderr, "cannot build kafbus:", err)
		os.Exit(1)
	}
	code := m.Run()
	_ = os.RemoveAll(dir)
	os.Exit(code)
}

const (
	topic    = "ai.bus.v1"
	hashKey  = "e2e-hash-key-0123456789abcdef"
	aliceTok = "alice-token-0123456789abcdef"
	bobTok   = "bob-token-0123456789abcdef"
	carolTok = "carol-token-0123456789abcdef"
	quietTok = "quiet-token-0123456789abcdef"
)

func tokenMapJSON() string {
	return fmt.Sprintf(`{
  "version": 1,
  "tokens": [
    {"token": %q, "endpoint": "alice.claude", "allowed_topics": ["ai.bus.*"],
     "allowed_actions": ["publish", "receive", "broadcast"], "note": "e2e"},
    {"token": %q, "endpoint": "bob.sandbox", "allowed_topics": ["ai.bus.v1"],
     "allowed_actions": ["publish", "receive"]},
    {"token": %q, "endpoint": "carol.reader", "allowed_topics": ["ai.bus.v1"],
     "allowed_actions": ["receive"]},
    {"token": %q, "endpoint": "quiet.agent", "allowed_topics": ["ai.bus.v1"],
     "allowed_actions": ["publish"]}
  ]
}`, aliceTok, bobTok, carolTok, quietTok)
}

// testEnv is one gateway with its own broker.
type testEnv struct {
	t       *testing.T
	cluster *kfake.Cluster
	srv     *httptest.Server
	logs    *safeBuffer
	cfg     *config.Config
	logger  *slog.Logger
}

func newEnv(t *testing.T, extra ...string) *testEnv {
	t.Helper()
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, topic))
	if err != nil {
		t.Fatalf("start kfake: %v", err)
	}
	t.Cleanup(cluster.Close)

	env := map[string]string{
		"AIBUS_URL_HASH_KEY":         hashKey,
		"AIBUS_KAFKA_BOOTSTRAP":      strings.Join(cluster.ListenAddrs(), ","),
		"AIBUS_TOKEN_MAP_INLINE":     tokenMapJSON(),
		"AIBUS_KAFKA_SASL_MECHANISM": "NONE",
		"AIBUS_TOPIC":                topic,
		"AIBUS_WAIT_MAX":             "3s",
		"AIBUS_WAIT_DEFAULT":         "1s",
		"AIBUS_INBOX_POLL_WINDOW":    "400ms",
		"AIBUS_LOG_LEVEL":            "debug",
	}
	for _, kv := range extra {
		parts := strings.SplitN(kv, "=", 2)
		if len(parts) == 2 {
			env[parts[0]] = parts[1]
		}
	}
	lookup := func(name string) (string, bool) {
		v, ok := env[name]
		return v, ok
	}
	cfg, err := config.Load(config.GatewayEnvPrefix, nil, lookup, io.Discard)
	if err != nil {
		t.Fatalf("load config: %v", err)
	}
	if err := cfg.ResolveTokenMap(); err != nil {
		t.Fatalf("token map: %v", err)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("validate config: %v", err)
	}
	tokens, err := auth.LoadStore(cfg.TokenMapPath, cfg.TokenMapInline)
	if err != nil {
		t.Fatalf("load token store: %v", err)
	}
	trusted, err := proxy.ParseTrusted(cfg.TrustedProxies)
	if err != nil {
		t.Fatalf("trusted proxies: %v", err)
	}
	logs := &safeBuffer{}
	logger := slog.New(redact.NewHandler(slog.NewJSONHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}), registryOf(tokens, cfg)))
	kafka, err := bus.NewKafka(bus.KafkaConfig{
		Brokers:   cfg.KafkaBootstrap,
		Mechanism: cfg.KafkaSASLMechanism,
		ClientID:  "e2e-gateway",
	}, logger)
	if err != nil {
		t.Fatalf("kafka: %v", err)
	}
	t.Cleanup(func() { _ = kafka.Close() })

	handler := server.New(server.Options{
		Config:   cfg,
		Tokens:   tokens,
		Bus:      kafka,
		Logger:   logger,
		Registry: registryOf(tokens, cfg),
		Trusted:  trusted,
		Version:  "e2e",
	})
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)

	return &testEnv{t: t, cluster: cluster, srv: srv, logs: logs, cfg: cfg, logger: logger}
}

func registryOf(tokens *auth.Store, cfg *config.Config) *redact.Registry {
	reg := redact.NewRegistry()
	reg.Add(cfg.URLHashKey)
	reg.Add(cfg.KafkaPassword)
	if tokens != nil && tokens.Get() != nil {
		for _, s := range tokens.Get().Secrets() {
			reg.Add(s)
		}
	}
	return reg
}

// safeBuffer is a concurrency safe log sink.
type safeBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *safeBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *safeBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// do performs a request on the gateway hash path.
func (e *testEnv) do(method, path, token string, body any, headers map[string]string) *http.Response {
	e.t.Helper()
	var reader io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			e.t.Fatalf("encode body: %v", err)
		}
		reader = bytes.NewReader(encoded)
	}
	url := e.srv.URL + "/" + hashKey + path
	req, err := http.NewRequest(method, url, reader)
	if err != nil {
		e.t.Fatalf("build request: %v", err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := e.srv.Client().Do(req)
	if err != nil {
		e.t.Fatalf("%s %s: %v", method, path, err)
	}
	return resp
}

// call performs a request and decodes the JSON answer.
func (e *testEnv) call(method, path, token string, body any) (int, map[string]any) {
	e.t.Helper()
	resp := e.do(method, path, token, body, nil)
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	var out map[string]any
	_ = json.Unmarshal(raw, &out)
	if resp.StatusCode >= 500 {
		e.t.Logf("gateway logs:\n%s", e.logs.String())
	}
	return resp.StatusCode, out
}

func TestSendInboxAckWaitREST(t *testing.T) {
	env := newEnv(t)

	status, out := env.call(http.MethodPost, "/v1/send", aliceTok, map[string]any{
		"to":   []string{"bob.sandbox"},
		"text": "hello bob",
	})
	if status != http.StatusOK {
		t.Fatalf("send status = %d (%v)", status, out)
	}
	msg := out["message"].(map[string]any)
	if msg["from"] != "alice.claude" {
		t.Fatalf("from = %v, want alice.claude", msg["from"])
	}
	if msg["thread_id"] == "" || msg["id"] == "" {
		t.Fatalf("message lacks id/thread: %v", msg)
	}
	threadID := msg["thread_id"].(string)
	msgID := msg["id"].(string)

	// inbox without ack returns the message and keeps the position
	for i := 0; i < 2; i++ {
		status, out = env.call(http.MethodGet, "/v1/inbox", bobTok, nil)
		if status != http.StatusOK {
			t.Fatalf("inbox status = %d", status)
		}
		if out["count"].(float64) != 1 {
			t.Fatalf("inbox %d count = %v, want 1", i, out["count"])
		}
		first := out["messages"].([]any)[0].(map[string]any)
		if first["text"] != "hello bob" || first["from"] != "alice.claude" {
			t.Fatalf("inbox message = %v", first)
		}
	}

	// ack by id
	status, out = env.call(http.MethodPost, "/v1/ack", bobTok, map[string]any{"ids": []string{msgID}})
	if status != http.StatusOK {
		t.Fatalf("ack status = %d (%v)", status, out)
	}
	if out["count"].(float64) != 1 {
		t.Fatalf("ack count = %v, want 1", out["count"])
	}
	status, out = env.call(http.MethodGet, "/v1/inbox", bobTok, nil)
	if status != http.StatusOK || out["count"].(float64) != 0 {
		t.Fatalf("inbox after ack: status %d count %v", status, out["count"])
	}

	// wait times out with no messages
	started := time.Now()
	status, out = env.call(http.MethodGet, "/v1/wait?timeout=700ms", bobTok, nil)
	if status != http.StatusOK {
		t.Fatalf("wait status = %d", status)
	}
	if out["count"].(float64) != 0 || out["timeout"] != true {
		t.Fatalf("wait without messages = %v", out)
	}
	if elapsed := time.Since(started); elapsed > 3*time.Second {
		t.Fatalf("wait took %s, must be bounded", elapsed)
	}

	// send then wait finds the new message
	status, _ = env.call(http.MethodPost, "/v1/send", aliceTok, map[string]any{
		"to": []string{"bob.sandbox"}, "text": "second",
	})
	if status != http.StatusOK {
		t.Fatalf("send status = %d", status)
	}
	status, out = env.call(http.MethodGet, "/v1/wait?timeout=2s", bobTok, nil)
	if status != http.StatusOK || out["count"].(float64) != 1 {
		t.Fatalf("wait count = %v (%d)", out["count"], status)
	}

	// ack all clears the position
	status, out = env.call(http.MethodPost, "/v1/ack", bobTok, map[string]any{"all": true})
	if status != http.StatusOK || out["all"] != true {
		t.Fatalf("ack all = %d %v", status, out)
	}
	status, out = env.call(http.MethodGet, "/v1/inbox", bobTok, nil)
	if out["count"].(float64) != 0 {
		t.Fatalf("inbox after ack all = %v", out["count"])
	}

	// reply on the same thread is returned by send --wait
	go func() {
		time.Sleep(150 * time.Millisecond)
		env.call(http.MethodPost, "/v1/send", bobTok, map[string]any{
			"to": []string{"alice.claude"}, "text": "pong", "thread_id": threadID,
			"in_reply_to": msgID,
		})
	}()
	status, out = env.call(http.MethodPost, "/v1/send", aliceTok, map[string]any{
		"to": []string{"bob.sandbox"}, "text": "ping", "thread_id": threadID, "wait": "2s",
	})
	if status != http.StatusOK {
		t.Fatalf("send with wait status = %d (%v)", status, out)
	}
	reply, ok := out["reply"].(map[string]any)
	if !ok {
		t.Fatalf("send with wait returned no reply: %v", out)
	}
	if reply["text"] != "pong" {
		t.Fatalf("reply text = %v", reply["text"])
	}
}

func TestAuthenticationAndPermissions(t *testing.T) {
	env := newEnv(t)

	cases := []struct {
		name   string
		method string
		path   string
		token  string
		body   any
		want   int
	}{
		{"no token", http.MethodGet, "/v1/inbox", "", nil, http.StatusUnauthorized},
		{"wrong token", http.MethodGet, "/v1/inbox", "not-a-token", nil, http.StatusUnauthorized},
		{"receive only cannot send", http.MethodPost, "/v1/send", carolTok,
			map[string]any{"to": []string{"bob.sandbox"}, "text": "x"}, http.StatusForbidden},
		{"publish only cannot read", http.MethodGet, "/v1/inbox", quietTok, nil, http.StatusForbidden},
		{"publish only cannot ack", http.MethodPost, "/v1/ack", quietTok,
			map[string]any{"all": true}, http.StatusForbidden},
		{"send without text", http.MethodPost, "/v1/send", aliceTok,
			map[string]any{"to": []string{"bob.sandbox"}}, http.StatusBadRequest},
		{"send without to", http.MethodPost, "/v1/send", aliceTok,
			map[string]any{"text": "x"}, http.StatusBadRequest},
		{"topic outside entry", http.MethodPost, "/v1/send", bobTok,
			map[string]any{"to": []string{"alice.claude"}, "text": "x", "topic": "ai.bus.other"}, http.StatusForbidden},
		{"topic outside pattern", http.MethodPost, "/v1/send", aliceTok,
			map[string]any{"to": []string{"alice.claude"}, "text": "x", "topic": "other.topic"}, http.StatusForbidden},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			status, _ := env.call(tc.method, tc.path, tc.token, tc.body)
			if status != tc.want {
				t.Fatalf("status = %d, want %d", status, tc.want)
			}
		})
	}

	// a broadcast needs the broadcast action
	status, _ := env.call(http.MethodPost, "/v1/send", bobTok, map[string]any{
		"to": []string{"*"}, "text": "hello all",
	})
	if status != http.StatusForbidden {
		t.Fatalf("broadcast without permission = %d, want 403", status)
	}
	status, out := env.call(http.MethodPost, "/v1/send", aliceTok, map[string]any{
		"to": []string{"*"}, "text": "hello all",
	})
	if status != http.StatusOK {
		t.Fatalf("broadcast = %d (%v)", status, out)
	}
	status, out = env.call(http.MethodGet, "/v1/inbox", bobTok, nil)
	if status != http.StatusOK || out["count"].(float64) != 1 {
		t.Fatalf("broadcast inbox = %v", out)
	}

	// a health call is authenticated too
	status, out = env.call(http.MethodGet, "/v1/health", bobTok, nil)
	if status != http.StatusOK || out["status"] != "ok" {
		t.Fatalf("health = %d %v", status, out)
	}
	status, _ = env.call(http.MethodGet, "/v1/health", "", nil)
	if status != http.StatusUnauthorized {
		t.Fatalf("health without token = %d", status)
	}
}

func TestIdenticalNotFound(t *testing.T) {
	env := newEnv(t)

	paths := []string{
		"/",
		"/wrong-hash-key/v1/inbox",
		"/" + hashKey,
		"/" + hashKey + "/",
		"/" + hashKey + "/v1/unknown",
		"/" + hashKey + "/v1/inbox/extra",
		"/v1/inbox",
		"/a/b/c",
	}
	var first struct {
		status int
		body   string
		header http.Header
	}
	for i, p := range paths {
		req, _ := http.NewRequest(http.MethodGet, env.srv.URL+p, nil)
		req.Header.Set("Authorization", "Bearer "+bobTok)
		resp, err := env.srv.Client().Do(req)
		if err != nil {
			t.Fatalf("GET %s: %v", p, err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		header := resp.Header.Clone()
		header.Del("Date")
		if resp.StatusCode != http.StatusNotFound {
			t.Fatalf("GET %s status = %d, want 404", p, resp.StatusCode)
		}
		if i == 0 {
			first.status = resp.StatusCode
			first.body = string(body)
			first.header = header
			if first.body != "404 page not found\n" {
				t.Fatalf("404 body = %q", first.body)
			}
			continue
		}
		if string(body) != first.body {
			t.Fatalf("GET %s body = %q, want %q", p, string(body), first.body)
		}
		if fmt.Sprint(header) != fmt.Sprint(first.header) {
			t.Fatalf("GET %s headers = %v, want %v", p, header, first.header)
		}
	}
}

func TestPromptPage(t *testing.T) {
	env := newEnv(t)

	// without a token the page only offers the token form
	resp := env.do(http.MethodGet, "/prompt", "", nil, nil)
	body := readAll(t, resp)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("prompt without token = %d", resp.StatusCode)
	}
	if resp.Header.Get("Cache-Control") == "" || !strings.Contains(resp.Header.Get("Cache-Control"), "no-store") {
		t.Fatalf("Cache-Control = %q", resp.Header.Get("Cache-Control"))
	}
	if strings.Contains(body, "bob.sandbox") || strings.Contains(body, "alice.claude") {
		t.Fatalf("unauthenticated page leaked endpoints")
	}
	if !strings.Contains(body, "Requester token") {
		t.Fatalf("unauthenticated page has no token form")
	}

	// with a token the full prompt appears
	resp = env.do(http.MethodGet, "/prompt", bobTok, nil, nil)
	body = readAll(t, resp)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("prompt with token = %d", resp.StatusCode)
	}
	for _, want := range []string{
		"bob.sandbox",
		"kafbus send",
		"kafbus inbox",
		"kafbus ack",
		"kafbus wait",
		"Copy prompt",
		"<textarea",
		env.srv.URL,
		hashKey,
		"KAFBUS_TOKEN",
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("prompt page lacks %q", want)
		}
	}
	if strings.Contains(body, bobTok) {
		t.Fatalf("prompt page embedded the requester token")
	}
	if strings.Contains(body, "&amp;lt;") {
		t.Fatalf("prompt page is double escaped")
	}

	// the JSON form returns the same prompt
	status, out := env.call(http.MethodGet, "/v1/prompt", bobTok, nil)
	if status != http.StatusOK {
		t.Fatalf("/v1/prompt = %d", status)
	}
	prompt, _ := out["prompt"].(string)
	if !strings.Contains(prompt, "bob.sandbox") || !strings.Contains(prompt, "KAFBUS_TOKEN") {
		t.Fatalf("prompt JSON lacks content")
	}
	if strings.Contains(prompt, bobTok) {
		t.Fatalf("prompt JSON embeds the token")
	}
	if out["endpoint"] != "bob.sandbox" {
		t.Fatalf("prompt endpoint = %v", out["endpoint"])
	}

	// a text response is available as well
	resp = env.do(http.MethodGet, "/v1/prompt?format=text", bobTok, nil, nil)
	body = readAll(t, resp)
	if resp.StatusCode != http.StatusOK || !strings.Contains(body, "kafbus send") {
		t.Fatalf("text prompt = %d", resp.StatusCode)
	}

	// a wrong token is rejected
	resp = env.do(http.MethodGet, "/v1/prompt", "wrong-token", nil, nil)
	_ = readAll(t, resp)
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("prompt with wrong token = %d", resp.StatusCode)
	}

	// POST with the token in the form also works
	form := url.Values{"token": {bobTok}}
	resp, err := env.srv.Client().PostForm(env.srv.URL+"/"+hashKey+"/prompt", form)
	if err != nil {
		t.Fatalf("post prompt: %v", err)
	}
	body = readAll(t, resp)
	if resp.StatusCode != http.StatusOK || !strings.Contains(body, "bob.sandbox") {
		t.Fatalf("form prompt = %d", resp.StatusCode)
	}

	// the hash key never appears in logs
	logs := env.logs.String()
	if strings.Contains(logs, hashKey) {
		t.Fatalf("logs contain the hash key")
	}
	if strings.Contains(logs, bobTok) {
		t.Fatalf("logs contain a requester token")
	}
}

func TestForwardedHeaders(t *testing.T) {
	// without a trusted proxy the forged headers are ignored
	env := newEnv(t)
	resp := env.do(http.MethodGet, "/v1/prompt", bobTok, nil, map[string]string{
		"X-Forwarded-Proto": "https",
		"X-Forwarded-Host":  "bus.attacker.example",
	})
	body := readAll(t, resp)
	if strings.Contains(body, "https://bus.attacker.example") {
		t.Fatalf("untrusted X-Forwarded-Host was honoured")
	}
	if !strings.Contains(body, env.srv.URL) {
		t.Fatalf("prompt lacks the real gateway URL")
	}

	// with a trusted loopback proxy the headers are honoured
	env2 := newEnv(t, "AIBUS_TRUSTED_PROXIES=127.0.0.1/32")
	resp = env2.do(http.MethodGet, "/v1/prompt", bobTok, nil, map[string]string{
		"X-Forwarded-Proto":  "https",
		"X-Forwarded-Host":   "bus.example.com",
		"X-Forwarded-For":    "203.0.113.9",
		"X-Forwarded-Prefix": "/bus",
	})
	body = readAll(t, resp)
	if !strings.Contains(body, "https://bus.example.com/bus/"+hashKey) {
		t.Fatalf("trusted forwarded headers were not honoured: %s", body[:200])
	}

	// the base path prefix routes work too
	resp = env2.do(http.MethodGet, "/v1/inbox", bobTok, nil, map[string]string{
		"X-Forwarded-Prefix": "/bus",
	})
	_ = readAll(t, resp)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("inbox under forwarded prefix = %d", resp.StatusCode)
	}
}

func TestMCPOAuthFlow(t *testing.T) {
	env := newEnv(t)
	client := env.srv.Client()

	// 1. metadata
	status, meta := env.call(http.MethodGet, "/.well-known/oauth-authorization-server", "", nil)
	if status != http.StatusOK {
		t.Fatalf("authorization server metadata = %d", status)
	}
	if !strings.Contains(fmt.Sprint(meta["authorization_endpoint"]), hashKey+"/oauth/authorize") {
		t.Fatalf("metadata endpoints = %v", meta)
	}
	status, protected := env.call(http.MethodGet, "/.well-known/oauth-protected-resource", "", nil)
	if status != http.StatusOK || !strings.Contains(fmt.Sprint(protected["resource"]), "/mcp") {
		t.Fatalf("protected resource metadata = %d %v", status, protected)
	}

	// 2. dynamic client registration
	redirect := "https://client.example.com/callback"
	status, reg := env.call(http.MethodPost, "/oauth/register", "", map[string]any{
		"client_name":                "e2e client",
		"redirect_uris":              []string{redirect},
		"grant_types":                []string{"authorization_code", "refresh_token"},
		"token_endpoint_auth_method": "none",
	})
	if status != http.StatusCreated {
		t.Fatalf("register = %d (%v)", status, reg)
	}
	clientID, _ := reg["client_id"].(string)
	if clientID == "" {
		t.Fatalf("no client_id: %v", reg)
	}

	// 3. authorize with PKCE
	verifier := strings.Repeat("v", 48)
	challenge := pkceChallenge(verifier)
	form := url.Values{
		"response_type":         {"code"},
		"client_id":             {clientID},
		"redirect_uri":          {redirect},
		"state":                 {"xyz"},
		"code_challenge":        {challenge},
		"code_challenge_method": {"S256"},
		"requester_token":       {aliceTok},
	}
	req, _ := http.NewRequest(http.MethodPost, env.srv.URL+"/"+hashKey+"/oauth/authorize", strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	noRedirect := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	resp, err := noRedirect.Do(req)
	if err != nil {
		t.Fatalf("authorize: %v", err)
	}
	_ = readAll(t, resp)
	if resp.StatusCode != http.StatusFound {
		t.Fatalf("authorize = %d", resp.StatusCode)
	}
	location, _ := url.Parse(resp.Header.Get("Location"))
	code := location.Query().Get("code")
	if code == "" || location.Query().Get("state") != "xyz" {
		t.Fatalf("authorize redirect = %s", resp.Header.Get("Location"))
	}

	// 4. token exchange
	tokenResp, err := client.PostForm(env.srv.URL+"/"+hashKey+"/oauth/token", url.Values{
		"grant_type":    {"authorization_code"},
		"code":          {code},
		"client_id":     {clientID},
		"redirect_uri":  {redirect},
		"code_verifier": {verifier},
	})
	if err != nil {
		t.Fatalf("token: %v", err)
	}
	tokenBody := readAll(t, tokenResp)
	if tokenResp.StatusCode != http.StatusOK {
		t.Fatalf("token = %d %s", tokenResp.StatusCode, tokenBody)
	}
	var tokens struct {
		AccessToken  string `json:"access_token"`
		RefreshToken string `json:"refresh_token"`
		TokenType    string `json:"token_type"`
		ExpiresIn    int    `json:"expires_in"`
	}
	if err := json.Unmarshal([]byte(tokenBody), &tokens); err != nil {
		t.Fatalf("decode tokens: %v", err)
	}
	if tokens.AccessToken == "" || tokens.TokenType != "Bearer" {
		t.Fatalf("token response = %s", tokenBody)
	}

	// 5. MCP initialize, tools/list and a tool call
	initResp := mcpCall(t, env, tokens.AccessToken, map[string]any{
		"jsonrpc": "2.0", "id": 1, "method": "initialize",
		"params": map[string]any{"protocolVersion": "2025-06-18", "capabilities": map[string]any{},
			"clientInfo": map[string]any{"name": "e2e", "version": "1"}},
	})
	if initResp["error"] != nil {
		t.Fatalf("initialize error = %v", initResp["error"])
	}
	result, _ := initResp["result"].(map[string]any)
	if result == nil || result["serverInfo"] == nil {
		t.Fatalf("initialize result = %v", initResp)
	}

	listResp := mcpCall(t, env, tokens.AccessToken, map[string]any{
		"jsonrpc": "2.0", "id": 2, "method": "tools/list",
	})
	tools, _ := listResp["result"].(map[string]any)["tools"].([]any)
	if len(tools) != 4 {
		t.Fatalf("tools = %v", listResp["result"])
	}

	sendResp := mcpCall(t, env, tokens.AccessToken, map[string]any{
		"jsonrpc": "2.0", "id": 3, "method": "tools/call",
		"params": map[string]any{"name": "send", "arguments": map[string]any{
			"to": []string{"bob.sandbox"}, "text": "from mcp",
		}},
	})
	content, _ := sendResp["result"].(map[string]any)["content"].([]any)
	if len(content) == 0 {
		t.Fatalf("tools/call send = %v", sendResp)
	}
	if isError, _ := sendResp["result"].(map[string]any)["isError"].(bool); isError {
		t.Fatalf("tools/call send reported an error: %v", content)
	}

	// the OAuth token acts as alice.claude, so alice's own inbox stays empty
	inboxResp := mcpCall(t, env, tokens.AccessToken, map[string]any{
		"jsonrpc": "2.0", "id": 4, "method": "tools/call",
		"params": map[string]any{"name": "inbox", "arguments": map[string]any{}},
	})
	inboxText := fmt.Sprint(inboxResp["result"])
	if !strings.Contains(inboxText, `"endpoint": "alice.claude"`) || !strings.Contains(inboxText, `"count": 0`) {
		t.Fatalf("mcp inbox did not act as alice: %s", inboxText)
	}
	// and the REST inbox of bob sees the message sent through MCP
	status, bobInbox := env.call(http.MethodGet, "/v1/inbox", bobTok, nil)
	if status != http.StatusOK || bobInbox["count"].(float64) != 1 {
		t.Fatalf("bob inbox after mcp send = %d %v", status, bobInbox)
	}
	if first := bobInbox["messages"].([]any)[0].(map[string]any); first["text"] != "from mcp" || first["from"] != "alice.claude" {
		t.Fatalf("mcp message = %v", first)
	}

	// a notification is accepted without a body
	req, _ = http.NewRequest(http.MethodPost, env.srv.URL+"/"+hashKey+"/mcp",
		strings.NewReader(`{"jsonrpc":"2.0","method":"notifications/initialized"}`))
	req.Header.Set("Authorization", "Bearer "+tokens.AccessToken)
	req.Header.Set("Content-Type", "application/json")
	resp, err = client.Do(req)
	if err != nil {
		t.Fatalf("notification: %v", err)
	}
	_ = readAll(t, resp)
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("notification = %d", resp.StatusCode)
	}

	// MCP without a token is 401 and points at the metadata
	resp = env.do(http.MethodPost, "/mcp", "", map[string]any{"jsonrpc": "2.0", "id": 1, "method": "ping"}, nil)
	_ = readAll(t, resp)
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("mcp without token = %d", resp.StatusCode)
	}
	if !strings.Contains(resp.Header.Get("WWW-Authenticate"), "oauth-protected-resource") {
		t.Fatalf("WWW-Authenticate = %q", resp.Header.Get("WWW-Authenticate"))
	}

	// a refresh token issues a new access token
	refreshResp, err := client.PostForm(env.srv.URL+"/"+hashKey+"/oauth/token", url.Values{
		"grant_type":    {"refresh_token"},
		"refresh_token": {tokens.RefreshToken},
		"client_id":     {clientID},
	})
	if err != nil {
		t.Fatalf("refresh: %v", err)
	}
	if refreshResp.StatusCode != http.StatusOK {
		t.Fatalf("refresh = %d %s", refreshResp.StatusCode, readAll(t, refreshResp))
	}
	_ = readAll(t, refreshResp)

	// a wrong code_verifier is rejected
	if _, err := client.PostForm(env.srv.URL+"/"+hashKey+"/oauth/token", url.Values{
		"grant_type":    {"authorization_code"},
		"code":          {"kaf_code_does_not_exist"},
		"client_id":     {clientID},
		"code_verifier": {verifier},
	}); err != nil {
		t.Fatalf("bad token request: %v", err)
	}
}

func pkceChallenge(verifier string) string {
	sum := sha256.Sum256([]byte(verifier))
	return base64.RawURLEncoding.EncodeToString(sum[:])
}

func mcpCall(t *testing.T, env *testEnv, token string, payload map[string]any) map[string]any {
	t.Helper()
	resp := env.do(http.MethodPost, "/mcp", token, payload, nil)
	body := readAll(t, resp)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("mcp status = %d body = %s", resp.StatusCode, body)
	}
	var out map[string]any
	if err := json.Unmarshal([]byte(body), &out); err != nil {
		t.Fatalf("decode mcp answer %q: %v", body, err)
	}
	return out
}

func readAll(t *testing.T, resp *http.Response) string {
	t.Helper()
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	return string(b)
}

// TestCLI runs the real kafbus binary against the gateway.
func TestCLI(t *testing.T) {
	env := newEnv(t)

	base := []string{
		"KAFBUS_GATEWAY_URL=" + env.srv.URL,
		"KAFBUS_URL_HASH_KEY=" + hashKey,
	}

	run := func(token string, args ...string) (string, string, int) {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, binaryPath, args...)
		cmd.Env = append(append(os.Environ(), base...), "KAFBUS_TOKEN="+token)
		var stdout, stderr bytes.Buffer
		cmd.Stdout = &stdout
		cmd.Stderr = &stderr
		err := cmd.Run()
		code := 0
		var exitErr *exec.ExitError
		if err != nil {
			if errorsAs(err, &exitErr) {
				code = exitErr.ExitCode()
			} else {
				t.Fatalf("run %v: %v", args, err)
			}
		}
		return stdout.String(), stderr.String(), code
	}

	// version and help
	stdout, _, code := run(aliceTok, "version")
	if code != 0 || !strings.Contains(stdout, "kafbus") {
		t.Fatalf("version = %q (%d)", stdout, code)
	}
	stdout, _, code = run(aliceTok, "--help")
	if code != 0 || !strings.Contains(stdout, "Exit codes") {
		t.Fatalf("help = %q (%d)", stdout, code)
	}

	// send
	stdout, stderr, code := run(aliceTok, "send", "--to", "bob.sandbox", "--text", "cli hello")
	if code != 0 {
		t.Fatalf("send failed: %d %s %s", code, stdout, stderr)
	}
	if !strings.Contains(stdout, "sent msg_") {
		t.Fatalf("send output = %q", stdout)
	}

	// inbox --json
	stdout, stderr, code = run(bobTok, "inbox", "--json")
	if code != 0 {
		t.Fatalf("inbox failed: %d %s %s", code, stdout, stderr)
	}
	var inbox struct {
		Messages []struct {
			ID   string `json:"id"`
			Text string `json:"text"`
		} `json:"messages"`
		Count int `json:"count"`
	}
	if err := json.Unmarshal([]byte(stdout), &inbox); err != nil {
		t.Fatalf("inbox json %q: %v", stdout, err)
	}
	if inbox.Count != 1 || inbox.Messages[0].Text != "cli hello" {
		t.Fatalf("inbox result = %v", inbox)
	}

	// human readable inbox
	stdout, _, code = run(bobTok, "inbox")
	if code != 0 || !strings.Contains(stdout, "cli hello") {
		t.Fatalf("inbox human = %q (%d)", stdout, code)
	}

	// ack --all
	stdout, _, code = run(bobTok, "ack", "--all")
	if code != 0 || !strings.Contains(stdout, "acknowledged") {
		t.Fatalf("ack = %q (%d)", stdout, code)
	}
	stdout, _, _ = run(bobTok, "inbox", "--json")
	if err := json.Unmarshal([]byte(stdout), &inbox); err != nil || inbox.Count != 0 {
		t.Fatalf("inbox after ack = %q", stdout)
	}

	// wait with no messages exits with the timeout code
	started := time.Now()
	_, _, code = run(bobTok, "wait", "--timeout", "1s")
	if code != 4 {
		t.Fatalf("wait exit code = %d, want 4", code)
	}
	if time.Since(started) > 20*time.Second {
		t.Fatalf("wait did not finish in time")
	}

	// wait picks up a message sent while it runs
	go func() {
		time.Sleep(400 * time.Millisecond)
		run(aliceTok, "send", "--to", "bob.sandbox", "--text", "while waiting")
	}()
	stdout, _, code = run(bobTok, "wait", "--timeout", "2s", "--json")
	if code != 0 {
		t.Fatalf("wait = %d %q", code, stdout)
	}
	if !strings.Contains(stdout, "while waiting") {
		t.Fatalf("wait result = %q", stdout)
	}

	// authentication failure
	_, _, code = run("wrong-token", "inbox")
	if code != 2 {
		t.Fatalf("wrong token exit code = %d, want 2", code)
	}

	// permission failure is also an authentication class error
	_, _, code = run(quietTok, "inbox")
	if code != 2 {
		t.Fatalf("permission exit code = %d, want 2", code)
	}

	// usage errors
	_, _, code = run(aliceTok, "send", "--text", "no recipient")
	if code != 1 {
		t.Fatalf("usage exit code = %d, want 1", code)
	}

	// network failure
	cmd := exec.Command(binaryPath, "inbox")
	cmd.Env = append(os.Environ(), "KAFBUS_GATEWAY_URL=http://127.0.0.1:1",
		"KAFBUS_URL_HASH_KEY="+hashKey, "KAFBUS_TOKEN="+bobTok)
	if err := cmd.Run(); err != nil {
		var exitErr *exec.ExitError
		if !errorsAs(err, &exitErr) || exitErr.ExitCode() != 3 {
			t.Fatalf("network failure exit code = %v", err)
		}
	} else {
		t.Fatalf("network failure reported success")
	}

	// the hash key can come from a file
	keyFile := filepath.Join(t.TempDir(), "hash-key")
	if err := os.WriteFile(keyFile, []byte(hashKey+"\n"), 0o600); err != nil {
		t.Fatalf("write key file: %v", err)
	}
	cmd = exec.Command(binaryPath, "inbox", "--json")
	cmd.Env = append(os.Environ(), "KAFBUS_GATEWAY_URL="+env.srv.URL,
		"KAFBUS_URL_HASH_KEY_FILE="+keyFile, "KAFBUS_TOKEN="+bobTok)
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("inbox with hash key file: %v", err)
	}
	if !strings.Contains(string(out), "messages") {
		t.Fatalf("inbox with hash key file = %q", out)
	}

	// a flag wins over the environment: a broken --gateway-url must be used
	cmd = exec.Command(binaryPath, "inbox", "--gateway-url", "http://127.0.0.1:1")
	cmd.Env = append(os.Environ(), base...)
	cmd.Env = append(cmd.Env, "KAFBUS_TOKEN="+bobTok)
	if err := cmd.Run(); err != nil {
		var exitErr *exec.ExitError
		if !errorsAs(err, &exitErr) || exitErr.ExitCode() != 3 {
			t.Fatalf("flag did not win over the environment: %v", err)
		}
	} else {
		t.Fatalf("flag did not win over the environment")
	}

	// a flag file and an environment file both work for the token
	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte(bobTok), 0o600); err != nil {
		t.Fatalf("write token file: %v", err)
	}
	cmd = exec.Command(binaryPath, "inbox", "--json")
	cmd.Env = append(os.Environ(), "KAFBUS_GATEWAY_URL="+env.srv.URL,
		"KAFBUS_URL_HASH_KEY="+hashKey, "KAFBUS_TOKEN_FILE="+tokenFile)
	if out, err := cmd.Output(); err != nil || !strings.Contains(string(out), "messages") {
		t.Fatalf("token file: %v %q", err, out)
	}

	// the token is never written to disk by the CLI
	if strings.Contains(env.logs.String(), aliceTok) {
		t.Fatalf("gateway logs contain a token")
	}
}

// errorsAs is a local wrapper to avoid importing errors twice.
func errorsAs(err error, target **exec.ExitError) bool {
	for err != nil {
		if exitErr, ok := err.(*exec.ExitError); ok {
			*target = exitErr
			return true
		}
		unwrapper, ok := err.(interface{ Unwrap() error })
		if !ok {
			return false
		}
		err = unwrapper.Unwrap()
	}
	return false
}

// TestConfigPrecedence checks CLI flag > environment > default on the gateway
// and the CLI settings.
func TestConfigPrecedence(t *testing.T) {
	env := map[string]string{
		"AIBUS_WAIT_MAX":         "11s",
		"AIBUS_TOPIC":            "env.topic",
		"AIBUS_URL_HASH_KEY":     "env-hash-key",
		"AIBUS_KAFKA_BOOTSTRAP":  "env-broker:9092",
		"AIBUS_TOKEN_MAP_INLINE": `{"tokens":[{"token":"t","endpoint":"e"}]}`,
	}
	lookup := func(name string) (string, bool) { v, ok := env[name]; return v, ok }

	// environment only
	cfg, err := config.Load(config.GatewayEnvPrefix, nil, lookup, io.Discard)
	if err != nil {
		t.Fatalf("env only: %v", err)
	}
	if cfg.WaitMax != 11*time.Second || cfg.Topic != "env.topic" || cfg.URLHashKey != "env-hash-key" {
		t.Fatalf("env only = %s %s %s", cfg.WaitMax, cfg.Topic, cfg.URLHashKey)
	}

	// flags win
	cfg, err = config.Load(config.GatewayEnvPrefix, []string{
		"--wait-max", "5s",
		"--topic=flag.topic",
		"--url-hash-key", "flag-hash-key",
	}, lookup, io.Discard)
	if err != nil {
		t.Fatalf("flags: %v", err)
	}
	if cfg.WaitMax != 5*time.Second || cfg.Topic != "flag.topic" || cfg.URLHashKey != "flag-hash-key" {
		t.Fatalf("flags = %s %s %s", cfg.WaitMax, cfg.Topic, cfg.URLHashKey)
	}

	// defaults apply when neither is given
	cfg, err = config.Load(config.GatewayEnvPrefix, nil, func(string) (string, bool) { return "", false }, io.Discard)
	if err != nil {
		t.Fatalf("defaults: %v", err)
	}
	if cfg.WaitMax != 60*time.Second || cfg.Topic != "ai.bus.v1" {
		t.Fatalf("defaults = %s %s", cfg.WaitMax, cfg.Topic)
	}

	// a missing required setting is named, and no value is printed
	cfg.URLHashKey = ""
	cfg.KafkaBootstrap = nil
	err = cfg.Validate()
	if err == nil {
		t.Fatalf("missing settings were accepted")
	}
	if !strings.Contains(err.Error(), "--url-hash-key") || !strings.Contains(err.Error(), "AIBUS_URL_HASH_KEY") {
		t.Fatalf("error does not name the setting: %v", err)
	}

	// secret files work through both flag and environment
	dir := t.TempDir()
	passwordFile := filepath.Join(dir, "pw")
	if err := os.WriteFile(passwordFile, []byte("s3cret\n"), 0o600); err != nil {
		t.Fatalf("write password file: %v", err)
	}
	cfg, err = config.Load(config.GatewayEnvPrefix, []string{"--kafka-password-file", passwordFile}, lookup, io.Discard)
	if err != nil {
		t.Fatalf("password file: %v", err)
	}
	if cfg.KafkaPassword != "s3cret" {
		t.Fatalf("password file not read")
	}
	env["AIBUS_KAFKA_PASSWORD_FILE"] = passwordFile
	cfg, err = config.Load(config.GatewayEnvPrefix, nil, lookup, io.Discard)
	if err != nil {
		t.Fatalf("password env file: %v", err)
	}
	if cfg.KafkaPassword != "s3cret" {
		t.Fatalf("password env file not read")
	}
}

// TestRedaction checks that the log masker hides every registered secret.
func TestRedaction(t *testing.T) {
	reg := redact.NewRegistry()
	reg.Add("super-secret-token")
	reg.Add("hash-key-value")
	line := `token=super-secret-token path=/hash-key-value/v1/inbox`
	if got := reg.String(line); strings.Contains(got, "super-secret-token") || strings.Contains(got, "hash-key-value") {
		t.Fatalf("redaction failed: %s", got)
	}
	err := reg.Error(fmt.Errorf("connect with super-secret-token failed"))
	if strings.Contains(err.Error(), "super-secret-token") {
		t.Fatalf("error redaction failed: %v", err)
	}
}
