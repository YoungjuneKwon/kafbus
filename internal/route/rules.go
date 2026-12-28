// Package route watches bus topics and hands matching messages to the AI
// sessions, files and databases named in a rule file.
package route

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"text/template"
	"time"

	"go.yaml.in/yaml/v3"

	"github.com/YoungjuneKwon/kafbus/internal/bus"
)

// Duration accepts "15m", "7d" or a number of seconds.
type Duration time.Duration

func (d *Duration) UnmarshalYAML(n *yaml.Node) error {
	v, err := ParseDuration(n.Value)
	if err != nil || v < 0 {
		return fmt.Errorf("line %d: %q is not a duration", n.Line, n.Value)
	}
	*d = Duration(v)
	return nil
}

func (d Duration) or(def time.Duration) time.Duration {
	if d == 0 {
		return def
	}
	return time.Duration(d)
}

// ParseDuration extends time.ParseDuration with days and bare seconds.
func ParseDuration(s string) (time.Duration, error) {
	s = strings.TrimSpace(s)
	var n float64
	var rest string
	if c, _ := fmt.Sscanf(s, "%g%s", &n, &rest); c == 1 {
		return time.Duration(n * float64(time.Second)), nil
	} else if c == 2 && rest == "d" {
		return time.Duration(n * 24 * float64(time.Hour)), nil
	}
	return time.ParseDuration(s)
}

// File is a rule file.
type File struct {
	Version int     `yaml:"version"`
	Rules   []*Rule `yaml:"rules"`
}

// Rule says which messages to act on and what to do with them.
type Rule struct {
	Name      string  `yaml:"name"`
	When      Cond    `yaml:"when"`
	PerTarget bool    `yaml:"per_target"`
	OncePer   *Tmpl   `yaml:"once_per"`
	OnceSeed  Strings `yaml:"once_seed"`
	Lane      *Tmpl   `yaml:"lane"`
	Stop      bool    `yaml:"stop"`
	// Concurrency bounds how many messages of the rule are worked on at once.
	Concurrency int     `yaml:"concurrency"`
	Limit       *Limit  `yaml:"limit"`
	Do          []*Step `yaml:"do"`
	OnError     []*Step `yaml:"on_error"`
}

// Limit bounds how often a rule runs for one conversation, so that agents
// answering each other come to an end.
type Limit struct {
	Max int      `yaml:"max"`
	Per Duration `yaml:"per"`
	By  *Tmpl    `yaml:"by"` // default: the thread
}

// Cond is a set of conditions that all have to hold. Every key inside "not"
// excludes on its own.
type Cond struct {
	// Endpoint matches messages addressed to one of these endpoints directly
	// or by broadcast, except the ones it sent itself.
	Endpoint  Strings             `yaml:"endpoint"`
	To        Patterns            `yaml:"to"`
	From      Patterns            `yaml:"from"`
	Kind      Patterns            `yaml:"kind"`
	Topic     Patterns            `yaml:"topic"`
	Thread    Patterns            `yaml:"thread"`
	Text      Patterns            `yaml:"text"`
	Meta      map[string]Patterns `yaml:"meta"`
	Broadcast *bool               `yaml:"broadcast"`
	// Result and Error look at the steps before, so only "if" has them.
	Result Patterns `yaml:"result"`
	Error  Patterns `yaml:"error"`
	Not    *Cond    `yaml:"not"`
}

// Step is one action, or a nested group of actions.
type Step struct {
	If              *Cond    `yaml:"if"`
	Timeout         Duration `yaml:"timeout"`
	Retry           *Retry   `yaml:"retry"`
	ContinueOnError bool     `yaml:"continue_on_error"`

	Steps    []*Step      `yaml:"steps"`
	Parallel []*Step      `yaml:"parallel"`
	Claude   *AgentStep   `yaml:"claude"`
	Opencode *AgentStep   `yaml:"opencode"`
	Publish  *PublishStep `yaml:"publish"`
	Reply    *PublishStep `yaml:"reply"`
	File     *FileStep    `yaml:"file"`
	DB       *DBStep      `yaml:"db"`
}

// Retry repeats a step that is known not to have taken effect.
type Retry struct {
	Times int      `yaml:"times"`
	Delay Duration `yaml:"delay"`
}

// AgentStep delivers a message to conversation sessions.
type AgentStep struct {
	Session Selector `yaml:"session"`
	// Mode is auto, run (wait for the answer) or notify (deliver and go on).
	Mode   string `yaml:"mode"`
	Prompt *Tmpl  `yaml:"prompt"`
	Model  string `yaml:"model"`
	// CourierModel is the model that hands a notification to a running Claude
	// session.
	CourierModel   string `yaml:"courier_model"`
	PermissionMode string `yaml:"permission_mode"`
	Agent          string `yaml:"agent"`
}

// Selector finds sessions by what they are about instead of by id.
type Selector struct {
	Title    []*Tmpl  `yaml:"-"`
	Keywords []*Tmpl  `yaml:"-"`
	Match    string   `yaml:"match"`
	Cwd      Patterns `yaml:"cwd"`
	State    string   `yaml:"state"`
	Within   Duration `yaml:"within"`
	Not      *struct {
		Title    Patterns `yaml:"title"`
		Keywords Patterns `yaml:"keywords"`
		Cwd      Patterns `yaml:"cwd"`
	} `yaml:"not"`
	OnMany string  `yaml:"on_many"`
	OnNone string  `yaml:"on_none"`
	Create *Create `yaml:"create"`

	RawTitle    Strings `yaml:"title"`
	RawKeywords Strings `yaml:"keywords"`
}

// Create describes the session opened when none is found.
type Create struct {
	Title *Tmpl  `yaml:"title"`
	Cwd   string `yaml:"cwd"`
}

// PublishStep writes a message to the bus.
type PublishStep struct {
	From      *Tmpl            `yaml:"from"`
	To        Tmpls            `yaml:"to"`
	Kind      string           `yaml:"kind"`
	Topic     string           `yaml:"topic"`
	Thread    *Tmpl            `yaml:"thread"`
	InReplyTo *Tmpl            `yaml:"in_reply_to"`
	Text      *Tmpl            `yaml:"text"`
	TextFile  string           `yaml:"text_file"`
	Meta      map[string]*Tmpl `yaml:"meta"`
}

// FileStep appends to a file.
type FileStep struct {
	Path *Tmpl `yaml:"path"`
	// Format is a template; without it the message JSON is written as one line.
	Format *Tmpl `yaml:"format"`
}

// DBStep stores the message as a row.
type DBStep struct {
	Driver string `yaml:"driver"`
	Path   string `yaml:"path"`
	DSNEnv string `yaml:"dsn_env"`
	Table  string `yaml:"table"`
}

// Tmpl is a text template over the message.
type Tmpl struct {
	src string
	t   *template.Template
}

func newTmpl(s string) (*Tmpl, error) {
	t, err := template.New("").Option("missingkey=zero").Funcs(template.FuncMap{
		"json": func(v any) (string, error) { b, err := json.Marshal(v); return string(b), err },
		"trunc": func(n int, s string) string {
			if r := []rune(s); len(r) > n {
				return string(r[:n])
			}
			return s
		},
		"join": func(sep string, l []string) string { return strings.Join(l, sep) },
	}).Parse(s)
	if err != nil {
		return nil, err
	}
	return &Tmpl{src: s, t: t}, nil
}

func (t *Tmpl) UnmarshalYAML(n *yaml.Node) error {
	v, err := newTmpl(n.Value)
	if err != nil {
		return fmt.Errorf("line %d: %w", n.Line, err)
	}
	*t = *v
	return nil
}

// Tmpls is a list of templates that also accepts a single value.
type Tmpls []*Tmpl

func (l *Tmpls) UnmarshalYAML(n *yaml.Node) error {
	if n.Kind == yaml.SequenceNode {
		var v []*Tmpl
		if err := n.Decode(&v); err != nil {
			return err
		}
		*l = v
		return nil
	}
	var t Tmpl
	if err := n.Decode(&t); err != nil {
		return err
	}
	*l = Tmpls{&t}
	return nil
}

func (t *Tmpl) render(env map[string]any) (string, error) {
	if t == nil {
		return "", nil
	}
	var b strings.Builder
	if err := t.t.Execute(&b, env); err != nil {
		return "", err
	}
	return strings.ReplaceAll(b.String(), "<no value>", ""), nil
}

func (t *Tmpl) or(env map[string]any, def string) (string, error) {
	if t == nil {
		return def, nil
	}
	return t.render(env)
}

// LoadFile reads and validates a rule file.
func LoadFile(path string) (*File, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	f, err := Parse(b)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	// Relative text files belong to the rule file, not to the working directory.
	var fix func([]*Step)
	fix = func(steps []*Step) {
		for _, s := range steps {
			fix(s.Steps)
			fix(s.Parallel)
			for _, p := range []*PublishStep{s.Publish, s.Reply} {
				if p != nil && p.TextFile != "" && !filepath.IsAbs(p.TextFile) {
					p.TextFile = filepath.Join(filepath.Dir(path), p.TextFile)
				}
			}
		}
	}
	for _, r := range f.Rules {
		fix(r.Do)
		fix(r.OnError)
	}
	return f, nil
}

// Parse decodes and validates a rule document. Unknown keys are errors, so a
// misspelled exclusion can never be ignored silently.
func Parse(b []byte) (*File, error) {
	dec := yaml.NewDecoder(bytes.NewReader(b))
	dec.KnownFields(true)
	var f File
	if err := dec.Decode(&f); err != nil {
		if errors.Is(err, io.EOF) {
			return nil, errors.New("the rule file is empty")
		}
		return nil, err
	}
	if f.Version != 1 {
		return nil, fmt.Errorf("version must be 1")
	}
	if len(f.Rules) == 0 {
		return nil, errors.New("no rules")
	}
	seen := map[string]bool{}
	for i, r := range f.Rules {
		if r == nil || r.Name == "" {
			return nil, fmt.Errorf("rule %d has no name", i+1)
		}
		if seen[r.Name] {
			return nil, fmt.Errorf("rule %q appears twice", r.Name)
		}
		seen[r.Name] = true
		if err := r.validate(); err != nil {
			return nil, fmt.Errorf("rule %q: %w", r.Name, err)
		}
	}
	return &f, nil
}

func (r *Rule) validate() error {
	if len(r.Do) == 0 {
		return errors.New("\"do\" is empty")
	}
	if r.PerTarget && len(r.When.Endpoint) == 0 && len(r.When.To) == 0 {
		return errors.New("per_target needs \"endpoint\" or \"to\" in \"when\"")
	}
	if r.When.looksBack() {
		return errors.New("\"result\" and \"error\" belong in the \"if\" of a step, not in \"when\"")
	}
	if r.Concurrency < 0 {
		return errors.New("concurrency must be positive")
	}
	if l := r.Limit; l != nil && (l.Max < 1 || l.Per <= 0) {
		return errors.New("limit needs max (at least 1) and per (for example 1h)")
	}
	if err := validateSteps(r, r.Do, "do"); err != nil {
		return err
	}
	return validateSteps(r, r.OnError, "on_error")
}

var identifier = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

func validateSteps(r *Rule, steps []*Step, where string) error {
	for i, s := range steps {
		at := fmt.Sprintf("%s[%d]", where, i)
		if s == nil {
			return fmt.Errorf("%s is empty", at)
		}
		n := 0
		for _, set := range []bool{s.Steps != nil, s.Parallel != nil, s.Claude != nil, s.Opencode != nil,
			s.Publish != nil, s.Reply != nil, s.File != nil, s.DB != nil} {
			if set {
				n++
			}
		}
		if n != 1 {
			return fmt.Errorf("%s needs exactly one action, it has %d", at, n)
		}
		if s.Retry != nil && (s.Steps != nil || s.Parallel != nil) {
			return fmt.Errorf("%s: put retry on the actions inside the group", at)
		}
		if err := validateSteps(r, append(append([]*Step{}, s.Steps...), s.Parallel...), at); err != nil {
			return err
		}
		for _, a := range []*AgentStep{s.Claude, s.Opencode} {
			if a == nil {
				continue
			}
			if err := a.validate(); err != nil {
				return fmt.Errorf("%s: %w", at, err)
			}
		}
		if s.Reply != nil && len(s.Reply.To) > 0 {
			return fmt.Errorf("%s: reply always answers the sender; use publish to choose \"to\"", at)
		}
		if p := s.Publish; p != nil && (len(p.To) == 0 || p.From == nil) {
			return fmt.Errorf("%s: publish needs \"from\" and \"to\"", at)
		}
		if p := s.Reply; p != nil && p.From == nil && len(r.When.Endpoint) == 0 {
			return fmt.Errorf("%s: reply needs \"from\" when the rule has no \"endpoint\"", at)
		}
		for _, p := range []*PublishStep{s.Publish, s.Reply} {
			if p != nil && p.Text != nil && p.TextFile != "" {
				return fmt.Errorf("%s: give text or text_file, not both", at)
			}
		}
		if s.File != nil && s.File.Path == nil {
			return fmt.Errorf("%s: file needs a path", at)
		}
		if d := s.DB; d != nil {
			if d.Table == "" {
				d.Table = "messages"
			}
			if !identifier.MatchString(d.Table) {
				return fmt.Errorf("%s: %q is not a table name", at, d.Table)
			}
			switch {
			case d.Driver == "sqlite" && d.Path != "" && d.DSNEnv == "":
			case d.Driver == "postgres" && d.DSNEnv != "" && d.Path == "":
			default:
				return fmt.Errorf("%s: db needs driver: sqlite with path, or driver: postgres with dsn_env", at)
			}
		}
	}
	return nil
}

func oneOf(name string, v *string, def string, allowed ...string) error {
	if *v == "" {
		*v = def
	}
	for _, a := range allowed {
		if *v == a {
			return nil
		}
	}
	return fmt.Errorf("%s must be one of %s, not %q", name, strings.Join(allowed, ", "), *v)
}

func (a *AgentStep) validate() error {
	s := &a.Session
	for _, l := range []struct {
		raw Strings
		out *[]*Tmpl
	}{{s.RawTitle, &s.Title}, {s.RawKeywords, &s.Keywords}} {
		for _, v := range l.raw {
			t, err := newTmpl(v)
			if err != nil {
				return err
			}
			if _, err := parsePattern(v); err != nil {
				return err
			}
			*l.out = append(*l.out, t)
		}
	}
	if len(s.Title) == 0 && len(s.Keywords) == 0 {
		return errors.New("session needs a title or keywords")
	}
	if s.OnNone == "create" && (s.Create == nil || s.Create.Title == nil) {
		return errors.New("on_none: create needs create.title")
	}
	return errors.Join(
		oneOf("mode", &a.Mode, "auto", "auto", "run", "notify"),
		oneOf("session.match", &s.Match, "any", "any", "all"),
		oneOf("session.state", &s.State, "any", "any", "running", "stopped"),
		oneOf("session.on_many", &s.OnMany, "none", "all", "latest_active", "newest", "oldest", "none"),
		oneOf("session.on_none", &s.OnNone, "fail", "fail", "create", "skip"),
	)
}

// looksBack reports whether the outcome of earlier steps matters.
func (c *Cond) looksBack() bool {
	return c != nil && (len(c.Result) > 0 || len(c.Error) > 0 || c.Not.looksBack())
}

// isAnswer tells messages that end an exchange. They are never answered, or two
// endpoints would answer each other forever.
func isAnswer(kind string) bool { return kind == "response" || kind == "reply" || kind == "error" }

// matches reports whether every given condition holds. env carries the outcome
// of earlier steps and may be nil.
func (c *Cond) matches(m *bus.Message, topic string, env map[string]any) bool {
	if c == nil {
		return true
	}
	for _, check := range c.checks(m, topic, env) {
		if !check {
			return false
		}
	}
	if c.Not != nil {
		for _, check := range c.Not.checks(m, topic, env) {
			if check {
				return false
			}
		}
		if c.Not.Not != nil && !c.Not.Not.matches(m, topic, env) {
			return false
		}
	}
	return true
}

func (c *Cond) checks(m *bus.Message, topic string, env map[string]any) []bool {
	var out []bool
	if len(c.Endpoint) > 0 {
		out = append(out, len(c.endpoints(m)) > 0)
	}
	if len(c.To) > 0 {
		hit := false
		for _, t := range m.To {
			hit = hit || c.To.match(t)
		}
		out = append(out, hit)
	}
	for _, f := range []struct {
		p Patterns
		v string
	}{{c.From, m.From}, {c.Kind, m.Kind}, {c.Topic, topic}, {c.Thread, m.ThreadID}} {
		if len(f.p) > 0 {
			out = append(out, f.p.match(f.v))
		}
	}
	if len(c.Text) > 0 {
		out = append(out, c.Text.contains(m.Text))
	}
	for k, p := range c.Meta {
		v, ok := m.Meta[k]
		out = append(out, ok && p.match(fmt.Sprint(v)))
	}
	for k, p := range map[string]Patterns{"result": c.Result, "error": c.Error} {
		if len(p) > 0 {
			v, _ := env[k].(string)
			out = append(out, p.contains(v))
		}
	}
	if c.Broadcast != nil {
		out = append(out, m.IsBroadcast() == *c.Broadcast)
	}
	return out
}

func (c *Cond) endpoints(m *bus.Message) []string {
	var out []string
	for _, e := range c.Endpoint {
		if m.From != e && m.AddressedTo(e) {
			out = append(out, e)
		}
	}
	return out
}

// targets returns the addresses a rule runs for. "meta.as" names the address a
// shared account speaks for; a message does not go back to that address.
func (r *Rule) targets(m *bus.Message) []string {
	list := r.When.endpoints(m)
	if len(r.When.Endpoint) == 0 {
		for _, t := range m.To {
			if len(r.When.To) > 0 && r.When.To.match(t) {
				list = append(list, t)
			}
		}
	}
	if r.PerTarget {
		out := []string{}
		for _, t := range bus.NormalizeTargets(list) {
			if t != m.Meta["as"] {
				out = append(out, t)
			}
		}
		return out
	}
	if len(list) > 0 {
		return list[:1]
	}
	return []string{""}
}

// ruleFiles lists the files behind a path: the file itself, or every .yaml and
// .yml file of a directory in name order.
func ruleFiles(path string) ([]string, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if !info.IsDir() {
		return []string{path}, nil
	}
	entries, err := os.ReadDir(path)
	if err != nil {
		return nil, err
	}
	var out []string
	for _, e := range entries {
		ext := filepath.Ext(e.Name())
		if !e.IsDir() && (ext == ".yaml" || ext == ".yml") && !strings.HasPrefix(e.Name(), ".") {
			out = append(out, filepath.Join(path, e.Name()))
		}
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("%s contains no .yaml files", path)
	}
	return out, nil
}

// LoadPath reads a rule file or a directory of rule files.
func LoadPath(path string) ([]*Rule, error) {
	files, err := ruleFiles(path)
	if err != nil {
		return nil, err
	}
	var out []*Rule
	from := map[string]string{}
	for _, p := range files {
		f, err := LoadFile(p)
		if err != nil {
			return nil, err
		}
		for _, r := range f.Rules {
			if other, ok := from[r.Name]; ok {
				return nil, fmt.Errorf("rule %q is in both %s and %s", r.Name, other, p)
			}
			from[r.Name] = p
			out = append(out, r)
		}
	}
	return out, nil
}

// Watcher notices edits of a rule path. A change is reported once it has been
// stable for one check, so a file is not read while it is being written.
type Watcher struct {
	Path             string
	reported, latest string
	started          bool
}

func (w *Watcher) fingerprint() string {
	files, err := ruleFiles(w.Path)
	if err != nil {
		return err.Error()
	}
	var b strings.Builder
	for _, p := range files {
		if info, err := os.Stat(p); err == nil {
			fmt.Fprintf(&b, "%s %d %d\n", p, info.Size(), info.ModTime().UnixNano())
		}
	}
	return b.String()
}

// Changed reports an edit since the last report.
func (w *Watcher) Changed() bool {
	now := w.fingerprint()
	if !w.started {
		w.started, w.reported, w.latest = true, now, now
		return false
	}
	stable := now == w.latest
	w.latest = now
	if stable && now != w.reported {
		w.reported = now
		return true
	}
	return false
}
