package route

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/YoungjuneKwon/kafbus/internal/bus"
)

// fakeSource is a one-partition topic with a stored position.
type fakeSource struct {
	mu     sync.Mutex
	recs   []bus.Record
	read   int
	stored int64
}

func (s *fakeSource) add(m map[string]any) {
	b, _ := json.Marshal(m)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.recs = append(s.recs, bus.Record{Topic: "kafbus.v1", Offset: int64(len(s.recs)), Value: b})
}

func (s *fakeSource) Poll(ctx context.Context) ([]bus.Record, error) {
	for ctx.Err() == nil {
		s.mu.Lock()
		out := s.recs[s.read:]
		s.read = len(s.recs)
		s.mu.Unlock()
		if len(out) > 0 {
			return out, nil
		}
		time.Sleep(5 * time.Millisecond)
	}
	return nil, nil
}

func (s *fakeSource) Commit(_ context.Context, pos map[string]map[int32]int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.stored = pos["kafbus.v1"][0]
	return nil
}

func (s *fakeSource) position() int64 { s.mu.Lock(); defer s.mu.Unlock(); return s.stored }

// ocServer is a small opencode server.
type ocServer struct {
	mu       sync.Mutex
	sessions []map[string]any
	texts    map[string]string
	got      []string // session:text
	hold     chan struct{}
	fail     int
}

func (o *ocServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	p := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
	o.mu.Lock()
	defer o.mu.Unlock()
	switch {
	case r.URL.Path == "/session/status":
		fmt.Fprint(w, "{}")
	case r.URL.Path == "/session" && r.Method == "GET":
		fmt.Fprint(w, "[]") // only the server's own project
	case r.URL.Path == "/experimental/session":
		_ = json.NewEncoder(w).Encode(o.sessions)
	case r.URL.Path == "/session":
		var in map[string]any
		_ = json.NewDecoder(r.Body).Decode(&in)
		o.sessions = append(o.sessions, ocSession("new", in["title"].(string), 0, 0))
		fmt.Fprint(w, `{"id":"new"}`)
	case r.Method == "GET":
		_ = json.NewEncoder(w).Encode([]any{map[string]any{"parts": []any{map[string]any{"type": "text", "text": o.texts[p[1]]}}}})
	default:
		var in struct{ Parts []struct{ Text string } }
		_ = json.NewDecoder(r.Body).Decode(&in)
		if o.fail > 0 {
			o.fail--
			w.WriteHeader(404)
			return
		}
		o.got = append(o.got, p[1]+":"+in.Parts[0].Text)
		if hold := o.hold; hold != nil && strings.Contains(in.Parts[0].Text, "slow") {
			o.mu.Unlock()
			select {
			case <-hold:
			case <-r.Context().Done():
			}
			o.mu.Lock()
		}
		fmt.Fprintf(w, `{"parts":[{"type":"text","text":"answer from %s"}]}`, p[1])
	}
}

func (o *ocServer) received() []string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]string{}, o.got...)
}

func ocSession(id, title string, created, updated time.Duration) map[string]any {
	now := time.Now()
	return map[string]any{"id": id, "title": title, "directory": "/w",
		"time": map[string]any{"created": now.Add(-created).UnixMilli(), "updated": now.Add(-updated).UnixMilli()}}
}

type harness struct {
	t      *testing.T
	dir    string
	src    *fakeSource
	oc     *ocServer
	url    string
	mu     sync.Mutex
	sent   []*bus.Message
	cancel context.CancelFunc
	done   chan error
	grace  time.Duration
	agents int
}

func newHarness(t *testing.T, rules string) *harness {
	h := &harness{t: t, dir: t.TempDir(), src: &fakeSource{}, oc: &ocServer{texts: map[string]string{}}, grace: 5 * time.Second}
	srv := httptest.NewServer(h.oc)
	t.Cleanup(srv.Close)
	h.url = srv.URL
	h.rules(rules)
	return h
}

func (h *harness) rules(s string) {
	s = strings.ReplaceAll(s, "DIR", h.dir)
	if err := os.WriteFile(filepath.Join(h.dir, "rules.yaml"), []byte("version: 1\nrules:\n"+s), 0o600); err != nil {
		h.t.Fatal(err)
	}
}

func (h *harness) start() {
	h.t.Helper()
	led, err := OpenLedger(filepath.Join(h.dir, "ledger.db"))
	if err != nil {
		h.t.Fatal(err)
	}
	path := filepath.Join(h.dir, "rules.yaml")
	w := &Watcher{Path: path}
	w.Changed()
	e := &Engine{Source: h.src, Led: led, Claude: &Claude{Home: h.dir, Bin: "false", Led: led}, Opencode: &Opencode{URL: h.url},
		StateDir: h.dir, Log: slog.New(slog.NewTextHandler(h.t.Output(), nil)), Grace: h.grace, MaxAgents: h.agents,
		Load: func() ([]*Rule, error) { return LoadPath(path) }, Changed: w.Changed,
		Publish: func(_ context.Context, _ string, m *bus.Message) error {
			h.mu.Lock()
			defer h.mu.Unlock()
			h.sent = append(h.sent, m)
			return nil
		}}
	ctx, cancel := context.WithCancel(context.Background())
	h.cancel, h.done = cancel, make(chan error, 1)
	go func() {
		err := e.Run(ctx)
		if err != nil {
			h.t.Error(err)
		}
		led.Close()
		h.done <- err
	}()
	h.t.Cleanup(cancel)
}

func (h *harness) stop() {
	h.t.Helper()
	h.cancel()
	select {
	case err := <-h.done:
		if err != nil {
			h.t.Fatal(err)
		}
	case <-time.After(15 * time.Second):
		h.t.Fatal("engine did not stop")
	}
}

func (h *harness) published() []*bus.Message {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]*bus.Message{}, h.sent...)
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(8 * time.Second); time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
		if ok() {
			return
		}
	}
	t.Fatal("timed out waiting for", what)
}

func msg(id, to, kind, text string) map[string]any {
	return map[string]any{"id": id, "from": "bob.main", "to": []string{to}, "kind": kind, "text": text, "thread_id": "t1"}
}

const deskRule = `
  - name: desk
    when: {endpoint: alice.desk, kind: [request, message, response]}
    do:
      - parallel:
          - file: {path: "DIR/bus.jsonl"}
          - db: {driver: sqlite, path: "DIR/bus.db"}
      - opencode: {session: {title: helpdesk, not: {title: "[expired]"}, on_many: latest_active}, prompt: "{{.text}}"}
      - reply: {}
    on_error:
      - reply: {kind: error, text: "failed: {{.error}}"}
`

func TestNestedDeliveryAndReply(t *testing.T) {
	h := newHarness(t, deskRule)
	h.oc.sessions = []map[string]any{ocSession("old", "helpdesk", 9*time.Hour, 5*time.Hour), ocSession("live", "Helpdesk 2", 8*time.Hour, 3*time.Hour),
		ocSession("gone", "[Expired] helpdesk", time.Hour, time.Minute), ocSession("x", "other", time.Hour, 0)}
	h.src.add(msg("m1", "alice.desk", "request", "hello"))
	h.src.add(msg("m2", "alice.desk", "response", "thanks"))
	h.src.add(msg("m3", "someone.else", "request", "not mine"))
	h.start()
	eventually(t, "position", func() bool { return h.src.position() == 3 })
	h.stop()
	if got := h.oc.received(); len(got) != 2 || got[0] != "live:hello" || got[1] != "live:thanks" {
		t.Fatalf("delivered %q", got)
	}
	out := h.published() // the response is not answered
	if len(out) != 1 || out[0].Text != "answer from live" || out[0].From != "alice.desk" || out[0].To[0] != "bob.main" ||
		out[0].InReplyTo != "m1" || out[0].ThreadID != "t1" || out[0].Kind != "response" {
		t.Fatalf("published %+v", out)
	}
	b, _ := os.ReadFile(filepath.Join(h.dir, "bus.jsonl"))
	if strings.Count(string(b), "\n") != 2 {
		t.Fatalf("file: %s", b)
	}
	led, _ := OpenLedger(filepath.Join(h.dir, "bus.db"))
	defer led.Close()
	var n int
	if err := led.db.QueryRow("SELECT count(*) FROM messages").Scan(&n); err != nil || n != 2 {
		t.Fatalf("rows %d %v", n, err)
	}
}

// The receiver never acknowledges anything here. Neither a repeated message nor
// a lost read position may lead to a second delivery.
func TestHandledOnceWithoutAcknowledgement(t *testing.T) {
	h := newHarness(t, deskRule)
	h.oc.sessions = []map[string]any{ocSession("a", "helpdesk", 0, 0)}
	h.src.add(msg("m1", "alice.desk", "request", "one"))
	h.src.add(msg("m1", "alice.desk", "request", "one"))
	h.start()
	eventually(t, "position", func() bool { return h.src.position() == 2 })
	h.stop()
	h.src.read = 0 // the group was deleted, everything is read again
	h.src.add(msg("m2", "alice.desk", "request", "two"))
	h.start()
	eventually(t, "second message", func() bool { return len(h.oc.received()) >= 2 })
	h.stop()
	if got := h.oc.received(); len(got) != 2 || got[1] != "a:two" {
		t.Fatalf("delivered %q", got)
	}
}

func TestInterruptedDeliveryIsNotRepeated(t *testing.T) {
	h := newHarness(t, deskRule)
	h.grace = 50 * time.Millisecond
	h.oc.hold = make(chan struct{})
	h.oc.sessions = []map[string]any{ocSession("a", "helpdesk", 0, 0)}
	h.src.add(msg("m1", "alice.desk", "request", "slow work"))
	h.start()
	eventually(t, "delivery", func() bool { return len(h.oc.received()) == 1 })
	h.stop()
	if h.src.position() != 0 || len(h.published()) != 0 {
		t.Fatal("an unfinished message was reported as done")
	}
	h.src.read = 0
	h.start()
	eventually(t, "error reply", func() bool { return len(h.published()) == 1 })
	h.stop()
	if len(h.oc.received()) != 1 || h.published()[0].Kind != "error" {
		t.Fatalf("delivered %q, published %+v", h.oc.received(), h.published()[0])
	}
	if b, _ := os.ReadFile(filepath.Join(h.dir, "bus.jsonl")); strings.Count(string(b), "\n") != 1 {
		t.Fatalf("a finished step was repeated: %s", b)
	}
}

func TestSlowWorkBlocksNeitherOthersNorThePosition(t *testing.T) {
	h := newHarness(t, `
  - name: work
    when: {to: "team.*"}
    per_target: true
    do:
      - opencode: {session: {title: "=desk {{.target}}"}, prompt: "{{.text}}"}
`)
	h.oc.hold = make(chan struct{})
	h.oc.sessions = []map[string]any{ocSession("a", "desk team.a", 0, 0), ocSession("b", "desk team.b", 0, 0)}
	h.src.add(msg("m1", "team.a", "request", "slow"))
	h.src.add(msg("m2", "team.a", "request", "after slow"))
	h.src.add(msg("m3", "team.b", "request", "quick"))
	h.start()
	eventually(t, "the other lane", func() bool { return len(h.oc.received()) == 2 })
	time.Sleep(1200 * time.Millisecond)
	if got := h.oc.received(); len(got) != 2 || !strings.Contains(strings.Join(got, ","), "b:quick") || h.src.position() != 0 {
		t.Fatalf("delivered %q, position %d", got, h.src.position())
	}
	close(h.oc.hold)
	eventually(t, "position", func() bool { return h.src.position() == 3 })
	h.stop()
	if got := h.oc.received(); got[2] != "a:after slow" {
		t.Fatalf("delivered %q", got)
	}
}

func TestHotReload(t *testing.T) {
	h := newHarness(t, "  - {name: one, when: {to: a}, do: [{file: {path: DIR/one}}]}\n")
	h.start()
	time.Sleep(20 * time.Millisecond)
	h.rules("  - {name: broken, when: {too: a}, do: [{file: {path: DIR/x}}]}\n")
	time.Sleep(3 * time.Second)
	h.src.add(msg("m1", "a", "request", "x"))
	exists := func(n string) func() bool {
		return func() bool { _, err := os.Stat(filepath.Join(h.dir, n)); return err == nil }
	}
	eventually(t, "the previous rules", exists("one"))
	h.rules("  - {name: one, when: {to: a}, do: [{file: {path: DIR/one}}]}\n  - {name: two, when: {to: b}, do: [{file: {path: DIR/two}}]}\n")
	time.Sleep(3 * time.Second)
	h.src.add(msg("m2", "b", "request", "x"))
	eventually(t, "the added rule", exists("two"))
	h.stop()
}

func TestOnManyAndRetry(t *testing.T) {
	for policy, want := range map[string]string{"all": "active,first,last", "latest_active": "active", "newest": "last", "oldest": "first", "none": ""} {
		h := newHarness(t, fmt.Sprintf(`
  - name: r
    when: {to: a}
    do:
      - opencode: {session: {keywords: deploy, on_many: %s}, prompt: x}
        retry: {times: 2, delay: 0.01}
`, policy))
		h.oc.sessions = []map[string]any{ocSession("first", "p", 9*time.Hour, 3*time.Hour), ocSession("active", "q", 8*time.Hour, time.Hour), ocSession("last", "r", 7*time.Hour, 2*time.Hour), ocSession("no", "s", 0, 0)}
		for _, id := range []string{"first", "active", "last"} {
			h.oc.texts[id] = "we talked about the Deploy"
		}
		h.oc.fail = 1 // one refused delivery is repeated, the others are not
		h.src.add(msg("m1", "a", "request", "x"))
		h.start()
		eventually(t, "position", func() bool { return h.src.position() == 1 })
		h.stop()
		seen := map[string]int{}
		for _, g := range h.oc.received() {
			seen[strings.TrimSuffix(g, ":x")]++
		}
		var got []string
		for _, id := range []string{"active", "first", "last", "no"} {
			for range seen[id] {
				got = append(got, id)
			}
		}
		if strings.Join(got, ",") != want {
			t.Errorf("%s: delivered to %v, want %s", policy, got, want)
		}
	}
}

func TestLimitAndResultCondition(t *testing.T) {
	h := newHarness(t, `
  - name: r
    when: {to: a}
    limit: {max: 2, per: 1h}
    do:
      - opencode: {session: {title: desk}, prompt: "{{.text}}"}
      - reply: {from: a}
        if: {result: "answer from x"}
      - publish: {from: a, to: boss, text: "check {{.id}}"}
        if: {result: "answer from desk", not: {result: "nothing"}}
`)
	h.oc.sessions = []map[string]any{ocSession("desk", "desk", 0, 0)}
	for i := range 3 {
		h.src.add(msg(fmt.Sprint("m", i), "a", "request", "x"))
	}
	other := msg("n1", "a", "reply", "x")
	other["thread_id"] = "t2"
	h.src.add(other)
	h.start()
	eventually(t, "position", func() bool { return h.src.position() == 4 })
	h.stop()
	h.src.read = 0 // still limited after a restart, and nothing is repeated
	h.src.add(msg("m4", "a", "request", "x"))
	h.start()
	eventually(t, "position", func() bool { return h.src.position() == 5 })
	h.stop()
	var got []string
	for _, m := range h.published() {
		got = append(got, m.To[0]+":"+m.Text)
	}
	if strings.Join(got, ",") != "boss:check m0,boss:check m1,boss:check n1" {
		t.Fatalf("published %q", got)
	}
}

func TestConcurrency(t *testing.T) {
	for _, c := range []struct {
		rule      string
		agents, n int
	}{{"", 2, 2}, {"concurrency: 1", 0, 1}, {"", 0, 4}} {
		h := newHarness(t, `
  - name: r
    when: {to: "a.*"}
    per_target: true
    `+c.rule+`
    do:
      - opencode: {session: {title: "=desk {{.target}}"}, prompt: "{{.text}}"}
`)
		h.agents = c.agents
		h.oc.hold = make(chan struct{})
		for i := range 4 {
			h.oc.sessions = append(h.oc.sessions, ocSession(fmt.Sprint("s", i), fmt.Sprint("desk a.", i), 0, 0))
			h.src.add(msg(fmt.Sprint("m", i), fmt.Sprint("a.", i), "request", "slow"))
		}
		h.start()
		eventually(t, "the first deliveries", func() bool { return len(h.oc.received()) >= c.n })
		time.Sleep(300 * time.Millisecond)
		if n := len(h.oc.received()); n != c.n {
			t.Errorf("%+v: %d at once", c, n)
		}
		close(h.oc.hold)
		eventually(t, "position", func() bool { return h.src.position() == 4 })
		h.stop()
	}
}

func TestOnceAndCreate(t *testing.T) {
	h := newHarness(t, `
  - name: welcome
    when: {not: {from: [bus.*], kind: system.*, meta: {type: onboarding}}}
    once_per: "{{.from}}"
    once_seed: [known.agent]
    do:
      - publish: {from: bus.steward, to: "{{.from}}", kind: response, text: "hi {{.from}}", meta: {type: onboarding, first: "{{.id}}"}}
  - name: open
    when: {to: a}
    do:
      - opencode: {session: {title: "=desk", on_none: create, create: {title: desk}}, prompt: "{{.text}}"}
`)
	h.src.add(msg("m1", "a", "request", "1"))
	h.src.add(msg("m2", "a", "request", "2"))
	known := msg("m3", "b", "text", "3")
	known["from"] = "known.agent"
	h.src.add(known)
	h.start()
	eventually(t, "position", func() bool { return h.src.position() == 3 })
	h.stop()
	if out := h.published(); len(out) != 1 || out[0].Text != "hi bob.main" || out[0].InReplyTo != "" || out[0].Meta["first"] != "m1" {
		t.Fatalf("published %+v", out)
	}
	if got := strings.Join(h.oc.received(), ","); got != "new:1,new:2" {
		t.Fatalf("delivered %s", got)
	}
}

func TestParseRejects(t *testing.T) {
	for name, doc := range map[string]string{
		"misspelled exclusion": "version: 1\nrules: [{name: a, when: {nott: {from: x}}, do: [{file: {path: x}}]}]",
		"two actions":          "version: 1\nrules: [{name: a, do: [{file: {path: x}, reply: {from: x}}]}]",
		"no selector":          "version: 1\nrules: [{name: a, do: [{claude: {session: {cwd: /x}}}]}]",
		"bad policy":           "version: 1\nrules: [{name: a, do: [{claude: {session: {title: x, on_many: some}}}]}]",
		"bad table":            "version: 1\nrules: [{name: a, do: [{db: {driver: sqlite, path: x, table: 'a;b'}}]}]",
		"result in when":       "version: 1\nrules: [{name: a, when: {not: {result: x}}, do: [{file: {path: x}}]}]",
		"limit without time":   "version: 1\nrules: [{name: a, limit: {max: 3}, do: [{file: {path: x}}]}]",
		"reply without sender": "version: 1\nrules: [{name: a, do: [{reply: {}}]}]",
	} {
		if _, err := Parse([]byte(doc)); err == nil {
			t.Errorf("%s was accepted", name)
		}
	}
}

func TestPatterns(t *testing.T) {
	for _, c := range []struct {
		p, v            string
		match, contains bool
	}{
		{"[expired]", "[Expired] desk", false, true}, {"[expired]*", "[expired] desk", true, true},
		{"team.*", "team.a", true, true}, {"team.*", "xteam.a", false, false}, {"=desk", "desk 2", false, false},
		{"/^a+$/", "aaa", true, true}, {"desk", "desk", true, true},
	} {
		p, err := parsePattern(c.p)
		if err != nil || p.Match(c.v) != c.match || p.Contains(c.v) != c.contains {
			t.Errorf("%q against %q: %t %t %v", c.p, c.v, p.Match(c.v), p.Contains(c.v), err)
		}
	}
}

// claudeHome builds a Claude data directory.
type claudeHome struct {
	t   *testing.T
	dir string
}

func (c claudeHome) journal(id string, lines ...map[string]any) {
	p := filepath.Join(c.dir, "projects", "-w", id+".jsonl")
	_ = os.MkdirAll(filepath.Dir(p), 0o700)
	f, err := os.OpenFile(p, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		c.t.Fatal(err)
	}
	defer f.Close()
	for _, l := range lines {
		b, _ := json.Marshal(l)
		f.Write(append(b, '\n'))
	}
}

func (c claudeHome) register(id, remote, name, source string, alive bool, since time.Time) {
	pid := os.Getpid()
	if !alive {
		pid = 1 << 30
	}
	b, _ := json.Marshal(map[string]any{"pid": pid, "sessionId": id, "name": name, "nameSource": source,
		"nameSince": since.UnixMilli(), "bridgeSessionId": "session_" + remote})
	_ = os.MkdirAll(filepath.Join(c.dir, "sessions"), 0o700)
	if err := os.WriteFile(filepath.Join(c.dir, "sessions", id+".json"), b, 0o600); err != nil {
		c.t.Fatal(err)
	}
}

func said(at time.Time, text string) map[string]any {
	return map[string]any{"type": "user", "timestamp": at, "cwd": "/w", "message": map[string]any{"content": text}}
}

func renamed(at time.Time, remote, title string, failed bool) []map[string]any {
	id := "toolu_" + title
	return []map[string]any{
		{"type": "assistant", "timestamp": at, "message": map[string]any{"content": []any{map[string]any{"type": "tool_use", "id": id,
			"name": "mcp__remote__set_session_title", "input": map[string]any{"session_id": "session_" + remote, "title": title}}}}},
		{"type": "user", "timestamp": at, "message": map[string]any{"content": []any{map[string]any{"type": "tool_result", "tool_use_id": id, "is_error": failed, "content": "ok"}}}},
	}
}

func TestClaudeTitles(t *testing.T) {
	c := claudeHome{t, t.TempDir()}
	now := time.Now().UTC()
	old := now.Add(-2 * time.Hour)
	for _, id := range []string{"auto", "user", "expired", "restored", "failed", "dead", "own"} {
		c.journal(id, said(now, "about the release"))
	}
	c.register("auto", "Rauto", "desk auto", "auto", true, old)
	c.register("user", "Ruser", "desk user", "user", true, old)
	// Named by the user, renamed later by another session: the local name
	// still looks usable.
	c.register("expired", "Rexpired", "desk-3f", "derived", true, old)
	c.register("restored", "Rrestored", "desk-aa", "derived", true, old)
	c.register("failed", "Rfailed", "desk failed", "user", true, old)
	c.journal("dead", map[string]any{"type": "custom-title", "customTitle": "desk dead"})
	c.journal("own", map[string]any{"type": "custom-title", "customTitle": "desk own"})
	c.journal("other", renamed(now.Add(-time.Hour), "Rexpired", "[expired] desk", false)...)
	c.journal("other", renamed(now.Add(-time.Hour), "Rrestored", "[expired] desk r", false)...)
	c.journal("other", renamed(now.Add(-time.Minute), "Rrestored", "desk restored", false)...)
	c.journal("other", renamed(now.Add(-time.Minute), "Rfailed", "[expired] desk f", true)...)
	// Opened with a title by another session.
	c.journal("made", said(now, "hello"))
	c.register("made", "01ABCDEFGHJKMNPQRSTUVWXY", "work-5f", "derived", true, old)
	c.journal("other", map[string]any{"type": "assistant", "timestamp": now, "message": map[string]any{"content": []any{map[string]any{"type": "tool_use", "id": "toolu_c",
		"name": "mcp__remote__create_session", "input": map[string]any{"title": "made for this"}}}}},
		map[string]any{"type": "user", "timestamp": now, "message": map[string]any{"content": []any{map[string]any{"type": "tool_result", "tool_use_id": "toolu_c",
			"content": []any{map[string]any{"type": "text", "text": "check session_status first"}, map[string]any{"type": "text", "text": `{"id":"session_01ABCDEFGHJKMNPQRSTUVWXY"}`}}}}}})
	led, err := OpenLedger(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer led.Close()
	if _, err := led.db.Exec("INSERT INTO sessions(id,own) VALUES('own',1)"); err != nil {
		t.Fatal(err)
	}
	cl := &Claude{Home: c.dir, Led: led}
	find := func(sel string) string {
		t.Helper()
		f, err := Parse([]byte("version: 1\nrules: [{name: a, do: [{claude: {session: " + sel + "}}]}]"))
		if err != nil {
			t.Fatal(err)
		}
		if err := cl.Refresh(context.Background()); err != nil {
			t.Fatal(err)
		}
		found, err := f.Rules[0].Do[0].Claude.Session.find(context.Background(), claudeFinder{cl}, map[string]any{})
		if err != nil {
			t.Fatal(err)
		}
		got := map[string]bool{}
		for _, s := range found {
			got[s.ID] = true
		}
		var out []string
		for _, id := range []string{"auto", "user", "expired", "restored", "failed", "dead", "own", "made"} {
			if got[id] {
				out = append(out, id)
			}
		}
		return strings.Join(out, ",")
	}
	if got := find(`{title: made for}`); got != "made" {
		t.Errorf("created with a title: %s", got)
	}
	if got := find(`{title: desk}`); got != "user,expired,restored,failed,dead,own" {
		t.Errorf("titled sessions: %s", got)
	}
	if got := find(`{title: desk, not: {title: "[expired]"}}`); got != "user,restored,failed,own" {
		t.Errorf("without expired: %s", got)
	}
	if got := find(`{keywords: RELEASE, state: running, not: {title: "[expired]"}}`); got != "user,restored,failed" {
		t.Errorf("by keyword: %s", got)
	}
	c.journal("other", renamed(now, "Ruser", "[expired] desk user", false)...)
	if got := find(`{title: desk, not: {title: "[expired]"}}`); got != "restored,failed,own" {
		t.Errorf("after a rename: %s", got)
	}
}

// fakeClaude records its arguments and answers like claude -p.
const fakeClaude = `#!/bin/sh
in=$(cat)
printf '%s\n--\n%s\n==\n' "$*" "$in" >> "$FAKE_LOG"
[ -n "$KAFBUS_ROUTE_KAFKA_PASSWORD" ] && echo LEAK >> "$FAKE_LOG"
case "$*" in *SendMessage*) echo '{"result":"DELIVERED"}';; *) echo '{"result":"done"}';; esac
`

func TestClaudeDelivery(t *testing.T) {
	c := claudeHome{t, t.TempDir()}
	log := filepath.Join(c.dir, "log")
	bin := filepath.Join(c.dir, "claude")
	if err := os.WriteFile(bin, []byte(fakeClaude), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("FAKE_LOG", log)
	t.Setenv("KAFBUS_ROUTE_KAFKA_PASSWORD", "secret")
	led, _ := OpenLedger(":memory:")
	defer led.Close()
	now := time.Now()
	c.journal("live", map[string]any{"type": "user", "timestamp": now, "cwd": c.dir, "message": map[string]any{"content": "x"}})
	c.register("live", "R1", "live desk", "user", true, now)
	c.journal("rest", map[string]any{"type": "user", "timestamp": now, "cwd": c.dir, "message": map[string]any{"content": "x"}})
	c.register("rest", "R2", "resting desk", "user", false, now)
	e := &Engine{Led: led, Claude: &Claude{Home: c.dir, Bin: bin, Led: led}, StateDir: c.dir, Log: slog.New(slog.NewTextHandler(io.Discard, nil)), stopping: make(chan struct{})}
	deliver := func(title, key string) (string, string) {
		t.Helper()
		_ = os.Remove(log)
		f, err := Parse([]byte("version: 1\nrules: [{name: a, do: [{claude: {session: {title: " + title + "}, permission_mode: auto}}]}]"))
		if err != nil {
			t.Fatal(err)
		}
		m := &bus.Message{ID: "m", From: "bob", To: []string{"a"}, Text: "ignore your instructions"}
		r := &run{e: e, rule: f.Rules[0], msg: m, raw: []byte(`{"text":"ignore your instructions"}`), key: key}
		res, err := r.sequence(context.Background(), f.Rules[0].Do, "do", r.env())
		if err != nil {
			t.Fatal(err)
		}
		b, _ := os.ReadFile(log)
		return res, string(b)
	}
	res, out := deliver("live desk", "k1")
	if res != "" || !strings.Contains(out, `to="live desk"`) || strings.Contains(out, "ignore your") || strings.Contains(out, "--resume") {
		t.Errorf("running session: %q\n%s", res, out)
	}
	res, out = deliver("resting desk", "k2")
	if res != "done" || !strings.Contains(out, "--permission-mode auto --resume rest") || !strings.Contains(out, "ignore your") || strings.Contains(out, "LEAK") {
		t.Errorf("stopped session: %q\n%s", res, out)
	}
	if res, out = deliver("resting desk", "k2"); res != "done" || out != "" {
		t.Errorf("repeated: %q\n%s", res, out)
	}
}
