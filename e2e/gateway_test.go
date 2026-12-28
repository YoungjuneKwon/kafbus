package e2e

import (
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"

	"github.com/YoungjuneKwon/kafbus/internal/auth"
)

// TestGatewayCommand runs "kafbus gateway serve" and the former binary name as
// processes, and checks that an MCP connection survives a restart.
func TestGatewayCommand(t *testing.T) {
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, topic))
	if err != nil {
		t.Fatal(err)
	}
	defer cluster.Close()
	dir := t.TempDir()
	former := filepath.Join(dir, "ai-bus-gateway")
	if out, err := exec.Command("go", "build", "-o", former, "../cmd/ai-bus-gateway").CombinedOutput(); err != nil {
		t.Fatalf("%v %s", err, out)
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()
	base := "http://" + addr + "/" + hashKey
	client := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	mcp := func(token string) int {
		req, _ := http.NewRequest("POST", base+"/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`))
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Content-Type", "application/json")
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		return resp.StatusCode
	}
	start := func(name string, args ...string) func() {
		t.Helper()
		var logs safeBuffer
		c := exec.Command(name, args...)
		c.Stderr = &logs
		c.Env = append(os.Environ(), "AIBUS_LISTEN="+addr, "AIBUS_URL_HASH_KEY="+hashKey, "AIBUS_TOKEN_MAP_INLINE="+tokenMapJSON(),
			"AIBUS_KAFKA_BOOTSTRAP="+strings.Join(cluster.ListenAddrs(), ","), "AIBUS_KAFKA_SASL_MECHANISM=NONE",
			"AIBUS_OAUTH_STATE_FILE="+filepath.Join(dir, "oauth.json"))
		if err := c.Start(); err != nil {
			t.Fatal(err)
		}
		for end := time.Now().Add(10 * time.Second); ; time.Sleep(20 * time.Millisecond) {
			if conn, err := net.Dial("tcp", addr); err == nil {
				conn.Close()
				break
			} else if time.Now().After(end) {
				t.Fatalf("%s does not listen: %s", name, logs.String())
			}
		}
		return func() {
			_ = c.Process.Signal(syscall.SIGTERM)
			if err := c.Wait(); err != nil {
				t.Fatalf("%v\n%s", err, logs.String())
			}
		}
	}
	decode := func(resp *http.Response, err error) map[string]any {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		var m map[string]any
		if json.Unmarshal(b, &m) != nil || resp.StatusCode >= 300 {
			t.Fatalf("%d %s", resp.StatusCode, b)
		}
		return m
	}

	stop := start(binaryPath, "gateway", "serve")
	reg := decode(client.Post(base+"/oauth/register", "application/json", strings.NewReader(`{"redirect_uris":["https://client.example.com/cb"]}`)))
	id := reg["client_id"].(string)
	resp, err := client.PostForm(base+"/oauth/authorize", url.Values{"response_type": {"code"}, "client_id": {id}, "redirect_uri": {"https://client.example.com/cb"},
		"code_challenge": {auth.S256Challenge("verifier")}, "code_challenge_method": {"S256"}, "requester_token": {aliceTok}})
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	loc, err := url.Parse(resp.Header.Get("Location"))
	if err != nil || loc.Query().Get("code") == "" {
		t.Fatalf("authorize: %d %v", resp.StatusCode, loc)
	}
	tok := decode(client.PostForm(base+"/oauth/token", url.Values{"grant_type": {"authorization_code"}, "client_id": {id},
		"redirect_uri": {"https://client.example.com/cb"}, "code": {loc.Query().Get("code")}, "code_verifier": {"verifier"}}))
	stop()

	stop = start(former, "serve")
	if code := mcp(tok["access_token"].(string)); code != http.StatusOK {
		t.Errorf("access token after the restart: %d", code)
	}
	tok = decode(client.PostForm(base+"/oauth/token", url.Values{"grant_type": {"refresh_token"}, "client_id": {id}, "refresh_token": {tok["refresh_token"].(string)}}))
	if code := mcp(tok["access_token"].(string)); code != http.StatusOK {
		t.Errorf("refreshed token: %d", code)
	}
	if code := mcp("kaf_at_unknown"); code != http.StatusUnauthorized {
		t.Errorf("unknown token: %d", code)
	}
	stop()
}
