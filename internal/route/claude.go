package route

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

// Session is a conversation that can receive a message.
type Session struct {
	ID      string
	Title   string
	Cwd     string
	Running bool
	// Address is the name a running Claude session is reached by.
	Address string
	Created time.Time
	Active  time.Time

	path   string   // Claude journal
	titles []string // every title that may be the current one
	// unverified: the session may have been renamed where this machine cannot
	// see it.
	unverified bool
}

// Claude finds and drives Claude Code sessions of this machine.
type Claude struct {
	Home string // ~/.claude
	Bin  string
	Led  *Ledger

	mu     sync.Mutex
	kwMemo map[string]kwState
	tails  map[string]journalInfo
}

// journalInfo is what List needs from a journal of a certain size.
type journalInfo struct {
	size            int64
	custom, cwd     string
	created, active time.Time
}

type kwState struct {
	pos int64
	hit bool
}

type registryEntry struct {
	PID        int    `json:"pid"`
	SessionID  string `json:"sessionId"`
	Cwd        string `json:"cwd"`
	ProcStart  string `json:"procStart"`
	Name       string `json:"name"`
	NameSource string `json:"nameSource"`
	NameSince  int64  `json:"nameSince"`
	Remote     string `json:"bridgeSessionId"`
	UpdatedAt  int64  `json:"updatedAt"`
	alive      bool
}

func remoteKey(s string) string {
	return strings.TrimPrefix(strings.TrimPrefix(s, "session_"), "cse_")
}

func processAlive(pid int, start string) bool {
	b, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		if _, statErr := os.Stat("/proc/self/stat"); statErr != nil { // no procfs
			return syscall.Kill(pid, 0) == nil
		}
		return false
	}
	// Fields after the parenthesised command name; start time is field 22.
	f := strings.Fields(string(b[bytes.LastIndexByte(b, ')')+1:]))
	return start == "" || (len(f) > 19 && f[19] == start)
}

func (c *Claude) registry() map[string]registryEntry {
	out := map[string]registryEntry{}
	files, _ := filepath.Glob(filepath.Join(c.Home, "sessions", "*.json"))
	for _, p := range files {
		b, err := os.ReadFile(p)
		if err != nil {
			continue
		}
		var e registryEntry
		if json.Unmarshal(b, &e) != nil || e.SessionID == "" {
			continue
		}
		e.alive = processAlive(e.PID, e.ProcStart)
		old, ok := out[e.SessionID]
		if !ok || (e.alive && !old.alive) || (e.alive == old.alive && e.UpdatedAt > old.UpdatedAt) {
			out[e.SessionID] = e
		}
	}
	return out
}

// Refresh reads what was added to the journals since the last call and records
// session titles. A session is often renamed by another session, and the only
// local trace of that is the tool call in the other session's journal.
func (c *Claude) Refresh(ctx context.Context) error {
	for id, e := range c.registry() {
		name, at := "", int64(0)
		if e.NameSource == "user" {
			name, at = e.Name, e.NameSince
		}
		if _, err := c.Led.db.Exec(`INSERT INTO sessions(id,remote,name,named_at) VALUES(?,?,?,?)
			ON CONFLICT(id) DO UPDATE SET remote=CASE WHEN excluded.remote='' THEN remote ELSE excluded.remote END,
			name=CASE WHEN excluded.named_at>=named_at AND excluded.name<>'' THEN excluded.name ELSE name END,
			named_at=max(named_at,excluded.named_at)`, id, remoteKey(e.Remote), name, at); err != nil {
			return err
		}
	}
	known := map[string]int64{}
	rows, err := c.Led.db.Query("SELECT path,pos FROM scanned")
	if err != nil {
		return err
	}
	for rows.Next() {
		var p string
		var n int64
		if err := rows.Scan(&p, &n); err != nil {
			rows.Close()
			return err
		}
		known[p] = n
	}
	rows.Close()
	return filepath.WalkDir(filepath.Join(c.Home, "projects"), func(p string, d fs.DirEntry, err error) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil || d.IsDir() || !strings.HasSuffix(p, ".jsonl") {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return nil
		}
		from := known[p]
		if info.Size() < from {
			from = 0
		}
		if info.Size() == from {
			return nil
		}
		pos, err := c.scanTitles(p, from, time.Since(info.ModTime()) < 10*time.Minute)
		if err != nil {
			return nil // unreadable journals are tried again next time
		}
		_, err = c.Led.db.Exec("INSERT OR REPLACE INTO scanned VALUES(?,?)", p, pos)
		return err
	})
}

var remoteID = regexp.MustCompile(`session_[0-9][A-Za-z0-9]{15,}`)

type block struct {
	Type      string          `json:"type"`
	Name      string          `json:"name"`
	ID        string          `json:"id"`
	Text      string          `json:"text"`
	ToolUseID string          `json:"tool_use_id"`
	IsError   bool            `json:"is_error"`
	Content   json.RawMessage `json:"content"`
	Input     struct {
		SessionID string `json:"session_id"`
		Title     string `json:"title"`
	} `json:"input"`
}

type journalLine struct {
	Type        string    `json:"type"`
	Timestamp   time.Time `json:"timestamp"`
	Cwd         string    `json:"cwd"`
	CustomTitle string    `json:"customTitle"`
	IsSidechain bool      `json:"isSidechain"`
	IsMeta      bool      `json:"isMeta"`
	Message     struct {
		Content json.RawMessage `json:"content"`
	} `json:"message"`
}

func (j *journalLine) blocks() []block {
	var l []block
	if len(j.Message.Content) > 0 && j.Message.Content[0] == '"' {
		var s string
		_ = json.Unmarshal(j.Message.Content, &s)
		return []block{{Type: "text", Text: s}}
	}
	_ = json.Unmarshal(j.Message.Content, &l)
	return l
}

// eachLine calls fn for every complete line after from and returns the position
// after the last complete line.
func eachLine(path string, from int64, fn func(start int64, line []byte) bool) (int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return from, err
	}
	defer f.Close()
	if _, err := f.Seek(from, io.SeekStart); err != nil {
		return from, err
	}
	r := bufio.NewReaderSize(f, 1<<20)
	pos := from
	var long []byte
	for {
		part, err := r.ReadSlice('\n')
		if errors.Is(err, bufio.ErrBufferFull) {
			long = append(long, part...)
			continue
		}
		if err != nil { // an unfinished last line is read again next time
			if errors.Is(err, io.EOF) {
				err = nil
			}
			return pos, err
		}
		line := part
		if len(long) > 0 {
			long = append(long, part...)
			line = long
		}
		start := pos
		pos += int64(len(line))
		if !fn(start, line) {
			return pos, nil
		}
		long = long[:0]
	}
}

func (c *Claude) scanTitles(path string, from int64, recent bool) (int64, error) {
	type call struct {
		remote, title string
		at            time.Time
		pos           int64
	}
	pending := map[string]call{}
	var dbErr error
	end, err := eachLine(path, from, func(start int64, line []byte) bool {
		interesting := bytes.Contains(line, []byte("set_session_title")) || bytes.Contains(line, []byte("create_session"))
		for id := range pending {
			interesting = interesting || bytes.Contains(line, []byte(id))
		}
		if !interesting {
			return true
		}
		var j journalLine
		if json.Unmarshal(line, &j) != nil {
			return true
		}
		for _, b := range j.blocks() {
			switch {
			case b.Type == "tool_use" && b.Input.Title != "" &&
				(strings.HasSuffix(b.Name, "set_session_title") || strings.HasSuffix(b.Name, "create_session")):
				pending[b.ID] = call{remoteKey(b.Input.SessionID), b.Input.Title, j.Timestamp, start}
			case b.Type == "tool_result":
				p, ok := pending[b.ToolUseID]
				if !ok {
					continue
				}
				delete(pending, b.ToolUseID)
				if p.remote == "" {
					p.remote = remoteKey(string(remoteID.Find(b.Content)))
				}
				if b.IsError || p.remote == "" {
					continue
				}
				if _, err := c.Led.db.Exec(`INSERT INTO titles VALUES(?,?,?) ON CONFLICT(remote) DO UPDATE
					SET title=excluded.title, at=excluded.at WHERE excluded.at>=at`, p.remote, p.title, p.at.UnixMilli()); err != nil {
					dbErr = err
				}
			}
		}
		return true
	})
	if recent { // the result of the last call may still be on its way
		for _, p := range pending {
			end = min(end, p.pos)
		}
	}
	return end, errors.Join(err, dbErr)
}

// List returns the sessions active since the given time that carry a title
// somebody gave them. Titles generated by the application do not count.
func (c *Claude) List(since time.Time) ([]*Session, error) {
	reg := c.registry()
	files, _ := filepath.Glob(filepath.Join(c.Home, "projects", "*", "*.jsonl"))
	var out []*Session
	for _, p := range files {
		info, err := os.Stat(p)
		if err != nil || info.ModTime().Before(since) {
			continue
		}
		s, err := c.load(p, info.Size(), reg)
		if err != nil {
			return nil, err
		}
		if s != nil && !s.Active.Before(since) {
			out = append(out, s)
		}
	}
	return out, nil
}

func (c *Claude) load(path string, size int64, reg map[string]registryEntry) (*Session, error) {
	s := &Session{ID: strings.TrimSuffix(filepath.Base(path), ".jsonl"), path: path}
	var remote, name, renamed string
	var namedAt, renamedAt int64
	var own bool
	err := c.Led.db.QueryRow("SELECT remote,name,named_at,own FROM sessions WHERE id=?", s.ID).Scan(&remote, &name, &namedAt, &own)
	if err != nil && !isNoRows(err) {
		return nil, err
	}
	if remote != "" {
		if err := c.Led.db.QueryRow("SELECT title,at FROM titles WHERE remote=?", remote).Scan(&renamed, &renamedAt); err != nil && !isNoRows(err) {
			return nil, err
		}
	}
	info, err := c.inspect(path, size)
	if err != nil {
		return nil, nil // an unreadable journal is not a candidate
	}
	custom := info.custom
	s.Created, s.Active, s.Cwd = info.created, info.active, info.cwd
	switch {
	case renamed != "" && renamedAt >= namedAt:
		s.Title, s.titles = renamed, []string{renamed}
		// Without a dated name it is unclear which of the two came last.
		if custom != "" && custom != renamed && namedAt == 0 {
			s.titles = append(s.titles, custom)
		}
	case name != "":
		s.Title, s.titles = name, []string{name}
	case custom != "":
		s.Title, s.titles = custom, []string{custom}
	default:
		return nil, nil
	}
	s.unverified = remote == "" && !own
	if e, ok := reg[s.ID]; ok {
		s.Running, s.Address = e.alive, e.Name
		if s.Cwd == "" {
			s.Cwd = e.Cwd
		}
	}
	return s, nil
}

// inspect reads both ends of a journal and remembers the result until the
// journal grows.
func (c *Claude) inspect(path string, size int64) (journalInfo, error) {
	c.mu.Lock()
	old, ok := c.tails[path]
	c.mu.Unlock()
	if ok && old.size == size {
		return old, nil
	}
	info := journalInfo{size: size}
	from := max(0, size-512<<10)
	if ok && old.size < size {
		info, from = old, max(from, old.size)
		info.size = size
	}
	end, err := eachLine(path, from, func(_ int64, line []byte) bool {
		var j journalLine
		if json.Unmarshal(line, &j) != nil {
			return true
		}
		if j.Type == "custom-title" {
			info.custom = j.CustomTitle
		}
		if (j.Type == "user" || j.Type == "assistant") && j.Timestamp.After(info.active) {
			info.active = j.Timestamp
		}
		return true
	})
	if err != nil {
		return info, err
	}
	info.size = end
	if info.created.IsZero() || info.cwd == "" {
		if _, err = eachLine(path, 0, func(start int64, line []byte) bool {
			var j journalLine
			if json.Unmarshal(line, &j) == nil {
				if info.created.IsZero() {
					info.created = j.Timestamp
				}
				if info.cwd == "" {
					info.cwd = j.Cwd
				}
			}
			return start < 1<<20 && (info.created.IsZero() || info.cwd == "")
		}); err != nil {
			return info, err
		}
	}
	c.mu.Lock()
	if c.tails == nil {
		c.tails = map[string]journalInfo{}
	}
	c.tails[path] = info
	c.mu.Unlock()
	return info, nil
}

// HasKeyword searches what was said in the conversation, not tool output.
func (c *Claude) HasKeyword(s *Session, p Pattern) (bool, error) {
	key := s.path + "\x00" + p.src
	c.mu.Lock()
	if c.kwMemo == nil {
		c.kwMemo = map[string]kwState{}
	}
	st := c.kwMemo[key]
	c.mu.Unlock()
	if st.hit {
		return true, nil
	}
	pos, err := eachLine(s.path, st.pos, func(_ int64, line []byte) bool {
		if !bytes.Contains(line, []byte(`"type":"user"`)) && !bytes.Contains(line, []byte(`"type":"assistant"`)) {
			return true
		}
		var j journalLine
		if json.Unmarshal(line, &j) != nil || j.IsSidechain || j.IsMeta || (j.Type != "user" && j.Type != "assistant") {
			return true
		}
		for _, b := range j.blocks() {
			if b.Type == "text" && p.Contains(b.Text) {
				st.hit = true
				return false
			}
		}
		return true
	})
	st.pos = pos
	c.mu.Lock()
	c.kwMemo[key] = st
	c.mu.Unlock()
	return st.hit, err
}

// childEnv drops the credentials of the router and the markers of a surrounding
// Claude session.
func childEnv() []string {
	var out []string
	for _, kv := range os.Environ() {
		skip := false
		for _, p := range []string{"KAFBUS_", "AIBUS_", "CLAUDE"} {
			skip = skip || strings.HasPrefix(kv, p)
		}
		if !skip || strings.HasPrefix(kv, "CLAUDE_CONFIG_DIR=") {
			out = append(out, kv)
		}
	}
	return out
}

func (c *Claude) exec(ctx context.Context, cwd, stdin string, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, c.Bin, args...)
	cmd.Dir, cmd.Env, cmd.Stdin = cwd, childEnv(), strings.NewReader(stdin)
	// The whole process group goes when the step is cancelled.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGTERM) }
	cmd.WaitDelay = 5 * time.Second
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Start(); err != nil {
		return "", err // nothing ran
	}
	err := cmd.Wait()
	var res struct {
		Result  string `json:"result"`
		IsError bool   `json:"is_error"`
	}
	decoded := json.Unmarshal(bytes.TrimSpace(stdout.Bytes()), &res) == nil
	switch {
	case ctx.Err() != nil:
		return "", maybeDone{fmt.Errorf("claude: %w", ctx.Err())}
	case err != nil:
		detail := strings.TrimSpace(stderr.String() + " " + res.Result)
		return "", maybeDone{fmt.Errorf("claude: %w: %s", err, tail(detail, 1000))}
	case !decoded:
		return "", maybeDone{errors.New("claude: the output is not JSON")}
	case res.IsError:
		return "", maybeDone{fmt.Errorf("claude: %s", tail(res.Result, 1000))}
	}
	return strings.TrimSpace(res.Result), nil
}

// Run continues a stopped session and returns its answer.
func (c *Claude) Run(ctx context.Context, s *Session, a *AgentStep, prompt string) (string, error) {
	return c.exec(ctx, s.Cwd, prompt, c.runArgs(a, "--resume", s.ID)...)
}

func (c *Claude) runArgs(a *AgentStep, more ...string) []string {
	args := []string{"-p", "--output-format", "json"}
	if a.PermissionMode != "" {
		args = append(args, "--permission-mode", a.PermissionMode)
	}
	if a.Model != "" {
		args = append(args, "--model", a.Model)
	}
	return append(args, more...)
}

// Create opens a titled session with the first prompt.
func (c *Claude) Create(ctx context.Context, a *AgentStep, title, cwd, prompt string) (string, error) {
	id := newUUID()
	if _, err := c.Led.db.Exec("INSERT INTO sessions(id,own) VALUES(?,1)", id); err != nil {
		return "", err
	}
	return c.exec(ctx, cwd, prompt, c.runArgs(a, "--session-id", id, "--name", title)...)
}

// Notify hands a short text to a running session. Only Claude Code itself can
// reach a running session, so a small model makes the one call. The courier
// sees nothing but the text built here, never the bus message.
func (c *Claude) Notify(ctx context.Context, s *Session, model, text, dir string) error {
	n := 0
	for _, e := range c.registry() {
		if e.alive && e.Name == s.Address {
			n++
		}
	}
	if n != 1 || s.Address == "" {
		return fmt.Errorf("claude: %d running sessions answer to the name %q; rename the session", n, s.Address)
	}
	if model == "" {
		model = "haiku"
	}
	ask := fmt.Sprintf("Call SendMessage exactly once with to=%s and the message below, verbatim. "+
		"If the tool reports success, reply with only DELIVERED. Otherwise reply with FAILED and the reason.\n\n%s",
		strconv.Quote(s.Address), text)
	out, err := c.exec(ctx, dir, ask, "-p", "--output-format", "json", "--model", model, "--setting-sources", "",
		"--strict-mcp-config", "--tools", "SendMessage,ListAgents", "--allowedTools", "SendMessage,ListAgents", "--no-session-persistence")
	switch {
	case err != nil:
		return err
	case strings.HasPrefix(out, "DELIVERED"):
		return nil
	case strings.HasPrefix(out, "FAILED"):
		return fmt.Errorf("claude: not delivered: %s", tail(out, 300))
	}
	return maybeDone{fmt.Errorf("claude: unclear courier answer: %s", tail(out, 300))}
}
