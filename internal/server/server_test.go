package server

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/YoungjuneKwon/kafbus/internal/auth"
	"github.com/YoungjuneKwon/kafbus/internal/bus"
	"github.com/YoungjuneKwon/kafbus/internal/config"
	"github.com/YoungjuneKwon/kafbus/internal/proxy"
	"github.com/YoungjuneKwon/kafbus/internal/redact"
)

const (
	testHash = "test-hash-key-0123456789"
	aliceTok = "alice-token-0123456789abcdef"
	readTok  = "reader-token-0123456789abcdef"
)

// fakeBus is a Bus that keeps everything in memory.
type fakeBus struct {
	mu         sync.Mutex
	published  []bus.Message
	messages   []bus.Received
	publishErr error
	fetchErr   error
	healthErr  error
	commits    []map[int32]int64
}

func (f *fakeBus) Publish(_ context.Context, _ string, msg *bus.Message) error {
	if f.publishErr != nil {
		return f.publishErr
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.published = append(f.published, *msg)
	return nil
}

func (f *fakeBus) Fetch(_ context.Context, req bus.FetchRequest) ([]bus.Received, error) {
	if f.fetchErr != nil {
		return nil, f.fetchErr
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []bus.Received
	for _, rec := range f.messages {
		if req.Match != nil && !req.Match(rec.Message) {
			continue
		}
		out = append(out, rec)
		if len(out) >= req.Max {
			break
		}
	}
	return out, nil
}

func (f *fakeBus) Commit(_ context.Context, _, _ string, offsets map[int32]int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	copied := map[int32]int64{}
	for k, v := range offsets {
		copied[k] = v
	}
	f.commits = append(f.commits, copied)
	return nil
}

func (f *fakeBus) EndOffsets(context.Context, string) (map[int32]int64, error) {
	return map[int32]int64{0: 5}, nil
}

func (f *fakeBus) Partitions(context.Context, string) ([]int32, error) { return []int32{0}, nil }

func (f *fakeBus) Health(context.Context) error { return f.healthErr }

func (f *fakeBus) Close() error { return nil }

func tokenMapDoc() string {
	return `{"tokens":[
	  {"token":"` + aliceTok + `","endpoint":"alice.claude","allowed_topics":["kafbus.*"],"allowed_actions":["publish","receive","broadcast"]},
	  {"token":"` + readTok + `","endpoint":"reader.agent","allowed_topics":["kafbus.v1"],"allowed_actions":["receive"]}
	]}`
}

// newTestServer builds a server with the given environment overrides.
func newTestServer(t *testing.T, fb *fakeBus, env map[string]string) *Server {
	t.Helper()
	values := map[string]string{
		"AIBUS_URL_HASH_KEY":         testHash,
		"AIBUS_KAFKA_BOOTSTRAP":      "broker:9092",
		"AIBUS_TOKEN_MAP_INLINE":     tokenMapDoc(),
		"AIBUS_KAFKA_SASL_MECHANISM": "NONE",
		"AIBUS_TOPIC":                "kafbus.v1",
		"AIBUS_WAIT_MAX":             "2s",
		"AIBUS_WAIT_DEFAULT":         "1s",
		"AIBUS_INBOX_POLL_WINDOW":    "50ms",
	}
	for k, v := range env {
		values[k] = v
	}
	lookup := func(name string) (string, bool) { v, ok := values[name]; return v, ok }
	cfg, err := config.Load(config.GatewayEnvPrefix, nil, lookup, io.Discard)
	if err != nil {
		t.Fatalf("config: %v", err)
	}
	if err := cfg.ResolveTokenMap(); err != nil {
		t.Fatalf("token map: %v", err)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("validate: %v", err)
	}
	tokens, err := auth.LoadStore("", cfg.TokenMapInline)
	if err != nil {
		t.Fatalf("token store: %v", err)
	}
	reg := redact.NewRegistry()
	reg.Add(cfg.URLHashKey)
	for _, s := range tokens.Get().Secrets() {
		reg.Add(s)
	}
	if fb == nil {
		fb = &fakeBus{}
	}
	return New(Options{
		Config:   cfg,
		Tokens:   tokens,
		Bus:      fb,
		Logger:   slog.New(redact.NewHandler(slog.NewJSONHandler(io.Discard, nil), reg)),
		Registry: reg,
		Trusted:  nil,
		Version:  "test",
	})
}

// request performs a call on the server and returns the recorder.
func request(t *testing.T, s *Server, method, path, token string, body []byte) *httptest.ResponseRecorder {
	t.Helper()
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	req := httptest.NewRequest(method, path, reader)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	rec := httptest.NewRecorder()
	s.ServeHTTP(rec, req)
	return rec
}

func TestNotFoundIsIdenticalEverywhere(t *testing.T) {
	s := newTestServer(t, nil, nil)
	paths := []string{
		"/",
		"/wrong/v1/inbox",
		"/" + testHash,
		"/" + testHash + "/",
		"/" + testHash + "/v1/nope",
		"/v1/inbox",
		"/" + testHash + "/V1/INBOX",
	}
	var base *httptest.ResponseRecorder
	for _, p := range paths {
		rec := request(t, s, http.MethodGet, p, aliceTok, nil)
		if rec.Code != http.StatusNotFound {
			t.Fatalf("%s = %d, want 404", p, rec.Code)
		}
		if rec.Body.String() != "404 page not found\n" {
			t.Fatalf("%s body = %q", p, rec.Body.String())
		}
		if base == nil {
			base = rec
			continue
		}
		if rec.Body.String() != base.Body.String() {
			t.Fatalf("%s body differs", p)
		}
		if fmt.Sprint(rec.Header()) != fmt.Sprint(base.Header()) {
			t.Fatalf("%s headers differ: %v vs %v", p, rec.Header(), base.Header())
		}
	}
}

func TestMethodNotAllowed(t *testing.T) {
	s := newTestServer(t, nil, nil)
	rec := request(t, s, http.MethodPost, "/"+testHash+"/v1/health", aliceTok, nil)
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("status = %d", rec.Code)
	}
	if rec.Header().Get("Allow") != "GET" {
		t.Fatalf("Allow = %q", rec.Header().Get("Allow"))
	}
	rec = request(t, s, http.MethodGet, "/"+testHash+"/mcp", aliceTok, nil)
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("mcp GET = %d", rec.Code)
	}
}

func TestBodyLimit(t *testing.T) {
	s := newTestServer(t, nil, map[string]string{"AIBUS_MAX_BODY_BYTES": "1024", "AIBUS_MAX_MESSAGE_BYTES": "512"})
	big := append([]byte(`{"to":["reader.agent"],"text":"`), bytes.Repeat([]byte("x"), 2048)...)
	big = append(big, []byte(`"}`)...)
	rec := request(t, s, http.MethodPost, "/"+testHash+"/v1/send", aliceTok, big)
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("status = %d body = %s", rec.Code, rec.Body.String())
	}
}

func TestRateLimit(t *testing.T) {
	s := newTestServer(t, nil, map[string]string{"AIBUS_RATE_LIMIT_RPS": "0.0001"})
	first := request(t, s, http.MethodGet, "/"+testHash+"/v1/inbox", aliceTok, nil)
	if first.Code != http.StatusOK {
		t.Fatalf("first = %d", first.Code)
	}
	second := request(t, s, http.MethodGet, "/"+testHash+"/v1/inbox", aliceTok, nil)
	if second.Code != http.StatusTooManyRequests {
		t.Fatalf("second = %d", second.Code)
	}
	if second.Header().Get("Retry-After") == "" {
		t.Fatalf("no Retry-After header")
	}
}

func TestFeatureToggles(t *testing.T) {
	off := newTestServer(t, nil, map[string]string{
		"AIBUS_PROMPT_PAGE_ENABLED": "false",
		"AIBUS_MCP_ENABLED":         "false",
	})
	for _, p := range []string{"/prompt", "/v1/prompt", "/mcp", "/oauth/register", "/.well-known/oauth-authorization-server"} {
		rec := request(t, off, http.MethodGet, "/"+testHash+p, aliceTok, nil)
		if rec.Code != http.StatusNotFound {
			t.Fatalf("%s with the feature off = %d", p, rec.Code)
		}
		if rec.Body.String() != "404 page not found\n" {
			t.Fatalf("%s body = %q", p, rec.Body.String())
		}
	}
}

func TestPromptPageEscapesAndHidesSecrets(t *testing.T) {
	doc := `{"tokens":[{"token":"` + aliceTok + `","endpoint":"alice<b>x","allowed_topics":["kafbus.v1"],"allowed_actions":["publish","receive"]}]}`
	s := newTestServer(t, nil, map[string]string{"AIBUS_TOKEN_MAP_INLINE": doc})
	rec := request(t, s, http.MethodGet, "/"+testHash+"/prompt", aliceTok, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
	body := rec.Body.String()
	if strings.Contains(body, "<b>x") {
		t.Fatalf("endpoint was not escaped")
	}
	if !strings.Contains(body, "&lt;b&gt;") {
		t.Fatalf("escaped endpoint missing")
	}
	if strings.Contains(body, aliceTok) {
		t.Fatalf("page embeds the token")
	}
	if !strings.Contains(rec.Header().Get("Cache-Control"), "no-store") {
		t.Fatalf("Cache-Control = %q", rec.Header().Get("Cache-Control"))
	}
	if rec.Header().Get("Content-Security-Policy") == "" {
		t.Fatalf("no CSP header")
	}
}

func TestHealthReportsBusFailure(t *testing.T) {
	fb := &fakeBus{healthErr: errors.New("broker down")}
	s := newTestServer(t, fb, nil)
	rec := request(t, s, http.MethodGet, "/"+testHash+"/v1/health", aliceTok, nil)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "unavailable") {
		t.Fatalf("body = %s", rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), testHash) {
		t.Fatalf("health response leaked the hash key")
	}
}

func TestSendForcesFromAndPublishes(t *testing.T) {
	fb := &fakeBus{}
	s := newTestServer(t, fb, nil)
	body := []byte(`{"from":"evil.endpoint","to":["reader.agent"],"text":"hi","thread_id":"t-1"}`)
	rec := request(t, s, http.MethodPost, "/"+testHash+"/v1/send", aliceTok, body)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d body = %s", rec.Code, rec.Body.String())
	}
	if len(fb.published) != 1 {
		t.Fatalf("published = %d", len(fb.published))
	}
	published := fb.published[0]
	if published.From != "alice.claude" {
		t.Fatalf("from = %q", published.From)
	}
	if published.ThreadID != "t-1" {
		t.Fatalf("thread id = %q", published.ThreadID)
	}
	if !strings.Contains(rec.Body.String(), `"from":"alice.claude"`) {
		t.Fatalf("response body = %s", rec.Body.String())
	}
}

func TestInboxAndAckByID(t *testing.T) {
	msg := bus.Message{ID: "msg_known", From: "alice.claude", To: []string{"reader.agent"}, Text: "one", ThreadID: "t"}
	fb := &fakeBus{messages: []bus.Received{{Message: msg, Topic: "kafbus.v1", Partition: 0, Offset: 3}}}
	s := newTestServer(t, fb, nil)

	rec := request(t, s, http.MethodGet, "/"+testHash+"/v1/inbox", readTok, nil)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "msg_known") {
		t.Fatalf("inbox = %d %s", rec.Code, rec.Body.String())
	}
	if len(fb.commits) != 0 {
		t.Fatalf("inbox committed without ack")
	}

	rec = request(t, s, http.MethodPost, "/"+testHash+"/v1/ack", readTok, []byte(`{"ids":["msg_known"]}`))
	if rec.Code != http.StatusOK {
		t.Fatalf("ack = %d %s", rec.Code, rec.Body.String())
	}
	if len(fb.commits) != 1 || fb.commits[0][0] != 4 {
		t.Fatalf("commit = %v", fb.commits)
	}

	rec = request(t, s, http.MethodPost, "/"+testHash+"/v1/ack", readTok, []byte(`{"ids":["msg_other"]}`))
	if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "unknown_ids") {
		t.Fatalf("unknown ack = %d %s", rec.Code, rec.Body.String())
	}

	rec = request(t, s, http.MethodPost, "/"+testHash+"/v1/ack", readTok, []byte(`{}`))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("empty ack = %d", rec.Code)
	}

	rec = request(t, s, http.MethodPost, "/"+testHash+"/v1/ack", readTok, []byte(`{"all":true}`))
	if rec.Code != http.StatusOK || len(fb.commits) != 2 || fb.commits[1][0] != 5 {
		t.Fatalf("ack all = %d %v", rec.Code, fb.commits)
	}
}

func TestInboxAckQueryParameter(t *testing.T) {
	msg := bus.Message{ID: "msg_1", From: "alice.claude", To: []string{"reader.agent"}, Text: "one"}
	fb := &fakeBus{messages: []bus.Received{{Message: msg, Topic: "kafbus.v1", Partition: 0, Offset: 0}}}
	s := newTestServer(t, fb, nil)
	rec := request(t, s, http.MethodGet, "/"+testHash+"/v1/inbox?ack=true", readTok, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), `"acked":true`) {
		t.Fatalf("body = %s", rec.Body.String())
	}
	rec = request(t, s, http.MethodGet, "/"+testHash+"/v1/inbox?ack=maybe", readTok, nil)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("bad ack parameter = %d", rec.Code)
	}
}

func TestWaitClampsToWaitMax(t *testing.T) {
	fb := &fakeBus{}
	s := newTestServer(t, fb, map[string]string{"AIBUS_WAIT_MAX": "300ms", "AIBUS_WAIT_DEFAULT": "200ms"})
	started := time.Now()
	rec := request(t, s, http.MethodGet, "/"+testHash+"/v1/wait?timeout=120s", readTok, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
	if elapsed := time.Since(started); elapsed > 2*time.Second {
		t.Fatalf("wait ignored wait-max: %s", elapsed)
	}
}

func TestMCPSurface(t *testing.T) {
	s := newTestServer(t, nil, nil)

	rec := request(t, s, http.MethodPost, "/"+testHash+"/mcp", "", []byte(`{"jsonrpc":"2.0","id":1,"method":"ping"}`))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated mcp = %d", rec.Code)
	}
	if !strings.Contains(rec.Header().Get("WWW-Authenticate"), "oauth-protected-resource") {
		t.Fatalf("WWW-Authenticate = %q", rec.Header().Get("WWW-Authenticate"))
	}

	rec = request(t, s, http.MethodPost, "/"+testHash+"/mcp", aliceTok, []byte(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"send"`) {
		t.Fatalf("tools/list = %d %s", rec.Code, rec.Body.String())
	}

	rec = request(t, s, http.MethodPost, "/"+testHash+"/mcp", aliceTok, []byte(`{"jsonrpc":"2.0","id":2,"method":"nope"}`))
	if !strings.Contains(rec.Body.String(), "-32601") {
		t.Fatalf("unknown method = %s", rec.Body.String())
	}

	rec = request(t, s, http.MethodPost, "/"+testHash+"/mcp", readTok, []byte(
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"send","arguments":{"to":["alice.claude"],"text":"x"}}}`))
	if !strings.Contains(rec.Body.String(), "not allowed to publish") {
		t.Fatalf("permission error = %s", rec.Body.String())
	}

	rec = request(t, s, http.MethodPost, "/"+testHash+"/mcp", aliceTok, nil)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("empty mcp body = %d", rec.Code)
	}
}

func TestOAuthEndpointsRequireKnownClient(t *testing.T) {
	s := newTestServer(t, nil, nil)
	rec := request(t, s, http.MethodGet, "/"+testHash+"/oauth/authorize?client_id=unknown&redirect_uri=https://x/y&code_challenge=abc&response_type=code", "", nil)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("unknown client = %d", rec.Code)
	}
	rec = request(t, s, http.MethodPost, "/"+testHash+"/oauth/token", "", []byte(`grant_type=authorization_code&code=nope`))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("bad token request = %d", rec.Code)
	}
	rec = request(t, s, http.MethodPost, "/"+testHash+"/oauth/register", "", []byte(`{"redirect_uris":[]}`))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("registration without redirect = %d", rec.Code)
	}
}

func TestOAuthAuthorizePageAllowsExternalRedirect(t *testing.T) {
	s := newTestServer(t, nil, nil)
	client, err := s.oauth.RegisterClient(auth.ClientRegistration{
		RedirectURIs:            []string{"https://client.example.com/callback"},
		GrantTypes:              []string{"authorization_code"},
		TokenEndpointAuthMethod: "none",
	})
	if err != nil {
		t.Fatalf("register client: %v", err)
	}
	query := url.Values{
		"response_type":         {"code"},
		"client_id":             {client.ID},
		"redirect_uri":          {"https://client.example.com/callback"},
		"code_challenge":        {"challenge"},
		"code_challenge_method": {"S256"},
	}
	rec := request(t, s, http.MethodGet, "/"+testHash+"/oauth/authorize?"+query.Encode(), "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("authorize page = %d %s", rec.Code, rec.Body.String())
	}
	if strings.Contains(rec.Header().Get("Content-Security-Policy"), "form-action") {
		t.Fatalf("authorize CSP blocks redirect to client: %q", rec.Header().Get("Content-Security-Policy"))
	}
}

func TestTrustedProxyHonoursHeaders(t *testing.T) {
	trusted, err := proxy.ParseTrusted([]string{"127.0.0.1/32"})
	if err != nil {
		t.Fatalf("trusted: %v", err)
	}
	s := newTestServer(t, nil, nil)
	s.trusted = trusted

	req := httptest.NewRequest(http.MethodGet, "/"+testHash+"/v1/prompt", nil)
	req.RemoteAddr = "127.0.0.1:1234"
	req.Header.Set("Authorization", "Bearer "+aliceTok)
	req.Header.Set("X-Forwarded-Proto", "https")
	req.Header.Set("X-Forwarded-Host", "bus.example.com")
	rec := httptest.NewRecorder()
	s.ServeHTTP(rec, req)
	if !strings.Contains(rec.Body.String(), "https://bus.example.com/"+testHash) {
		t.Fatalf("forwarded host was not used")
	}
}

func TestLogsNeverContainSecrets(t *testing.T) {
	var buf bytes.Buffer
	values := map[string]string{
		"AIBUS_URL_HASH_KEY":         testHash,
		"AIBUS_KAFKA_BOOTSTRAP":      "broker:9092",
		"AIBUS_TOKEN_MAP_INLINE":     tokenMapDoc(),
		"AIBUS_KAFKA_SASL_MECHANISM": "NONE",
	}
	lookup := func(name string) (string, bool) { v, ok := values[name]; return v, ok }
	cfg, err := config.Load(config.GatewayEnvPrefix, nil, lookup, io.Discard)
	if err != nil {
		t.Fatalf("config: %v", err)
	}
	tokens, err := auth.LoadStore("", cfg.TokenMapInline)
	if err != nil {
		t.Fatalf("tokens: %v", err)
	}
	reg := redact.NewRegistry()
	reg.Add(cfg.URLHashKey)
	for _, s := range tokens.Get().Secrets() {
		reg.Add(s)
	}
	logger := slog.New(redact.NewHandler(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}), reg))
	s := New(Options{Config: cfg, Tokens: tokens, Bus: &fakeBus{}, Logger: logger, Registry: reg, Version: "test"})

	request(t, s, http.MethodGet, "/"+testHash+"/v1/inbox", aliceTok, nil)
	request(t, s, http.MethodGet, "/"+testHash+"/v1/inbox", "wrong-token-value", nil)
	request(t, s, http.MethodGet, "/wrong-hash/v1/inbox", aliceTok, nil)

	logs := buf.String()
	if strings.Contains(logs, testHash) {
		t.Fatalf("logs contain the hash key: %s", logs)
	}
	if strings.Contains(logs, aliceTok) {
		t.Fatalf("logs contain a token")
	}
	if strings.Contains(logs, "wrong-hash") && !strings.Contains(logs, "***") {
		t.Fatalf("no masking happened: %s", logs)
	}
}

func TestMissingTokenBodyIsNotLogged(t *testing.T) {
	// The prompt form carries the token in the body; it must not appear in logs.
	var buf bytes.Buffer
	reg := redact.NewRegistry()
	reg.Add(aliceTok)
	logger := slog.New(redact.NewHandler(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}), reg))
	s := newTestServer(t, nil, nil)
	s.log = logger

	form := "token=" + aliceTok
	req := httptest.NewRequest(http.MethodPost, "/"+testHash+"/prompt", strings.NewReader(form))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rec := httptest.NewRecorder()
	s.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "alice.claude") {
		t.Fatalf("form prompt = %d", rec.Code)
	}
	if strings.Contains(buf.String(), aliceTok) {
		t.Fatalf("logs contain the token")
	}
}

func TestPromptJSONTextFormat(t *testing.T) {
	s := newTestServer(t, nil, nil)
	req := httptest.NewRequest(http.MethodGet, "/"+testHash+"/v1/prompt?format=text", nil)
	req.Header.Set("Authorization", "Bearer "+aliceTok)
	req.Header.Set("Accept", "text/plain")
	rec := httptest.NewRecorder()
	s.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
	if !strings.HasPrefix(rec.Header().Get("Content-Type"), "text/plain") {
		t.Fatalf("content type = %q", rec.Header().Get("Content-Type"))
	}
	if !strings.Contains(rec.Body.String(), "kafbus send") {
		t.Fatalf("text prompt lacks usage")
	}
}

func TestSplitHash(t *testing.T) {
	s := newTestServer(t, nil, nil)
	cases := []struct {
		path string
		rest string
		ok   bool
	}{
		{"/" + testHash + "/v1/send", "/v1/send", true},
		{"/" + testHash, "/", true},
		{"/wrong/v1/send", "", false},
		{testHash, "", false},
		{"/" + testHash + "x/v1/send", "", false},
	}
	for _, c := range cases {
		rest, ok := s.splitHash(c.path)
		if rest != c.rest || ok != c.ok {
			t.Fatalf("splitHash(%q) = %q,%v want %q,%v", c.path, rest, ok, c.rest, c.ok)
		}
	}
}
