package route

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"time"
)

// Status is what a running router tells about itself in its state directory.
type Status struct {
	Running     bool       `json:"running"`
	PID         int        `json:"pid"`
	Version     string     `json:"version"`
	Started     time.Time  `json:"started"`
	Updated     time.Time  `json:"updated"`
	Rules       int        `json:"rules"`
	RulesLoaded time.Time  `json:"rules_loaded"`
	RulesError  string     `json:"rules_error,omitempty"`
	Handled     int        `json:"handled"`
	Failed      int        `json:"failed"`
	Limited     int        `json:"limited"`
	Queued      int        `json:"queued"`
	Working     []Work     `json:"working"`
	LastFailure *Failure   `json:"last_failure,omitempty"`
	Positions   []Position `json:"positions"`
}

// Work is a message in progress.
type Work struct {
	Rule   string    `json:"rule"`
	Target string    `json:"target,omitempty"`
	ID     string    `json:"id"`
	From   string    `json:"from"`
	Since  time.Time `json:"since"`
}

// Failure is the last rule that failed.
type Failure struct {
	At    time.Time `json:"at"`
	Rule  string    `json:"rule"`
	ID    string    `json:"id"`
	From  string    `json:"from"`
	Error string    `json:"error"`
}

// Position is the first unfinished offset of a partition.
type Position struct {
	Topic     string `json:"topic"`
	Partition int32  `json:"partition"`
	Offset    int64  `json:"offset"`
	Behind    int64  `json:"behind"`
}

// saveStatus writes the status when something changed, and now and then to show
// that the loop is alive.
func (e *Engine) saveStatus(force bool) {
	if e.DryRun || e.StateDir == "" {
		return
	}
	s := e.status
	s.Rules, s.Working, s.Positions = len(e.rules), []Work{}, []Position{}
	for _, q := range e.lanes {
		j := q[0]
		s.Queued += len(q) - 1
		s.Working = append(s.Working, Work{Rule: j.run.rule.Name, Target: j.run.target, ID: j.run.msg.ID, From: j.run.msg.From, Since: j.from})
	}
	sort.Slice(s.Working, func(a, b int) bool { return s.Working[a].Since.Before(s.Working[b].Since) })
	ends, _ := e.Source.(interface{ End(string, int32) int64 })
	for t, parts := range e.parts {
		for n, p := range parts {
			pos := Position{Topic: t, Partition: n, Offset: p.position()}
			if ends != nil {
				pos.Behind = max(0, ends.End(t, n)-pos.Offset)
			}
			s.Positions = append(s.Positions, pos)
		}
	}
	sort.Slice(s.Positions, func(a, b int) bool {
		x, y := s.Positions[a], s.Positions[b]
		return x.Topic < y.Topic || x.Topic == y.Topic && x.Partition < y.Partition
	})
	key := func(s Status) string { s.Updated = time.Time{}; b, _ := json.Marshal(s); return string(b) }
	now := key(s)
	if !force && now == e.lastStatus && time.Since(e.written) < 30*time.Second {
		return
	}
	s.Updated = time.Now()
	b, _ := json.Marshal(s)
	tmp := filepath.Join(e.StateDir, ".status.json")
	if err := os.WriteFile(tmp, b, 0o600); err == nil {
		err = os.Rename(tmp, filepath.Join(e.StateDir, "status.json"))
		if err == nil {
			e.lastStatus, e.written = now, time.Now()
		}
	}
}

// ReadStatus reads the status of the router that uses a state directory.
func ReadStatus(dir string) (*Status, error) {
	b, err := os.ReadFile(filepath.Join(dir, "status.json"))
	if err != nil {
		return nil, err
	}
	var s Status
	return &s, json.Unmarshal(b, &s)
}

// Print writes the status for people or programs.
func (s *Status) Print(w io.Writer, asJSON bool) error {
	if asJSON {
		enc := json.NewEncoder(w)
		enc.SetIndent("", "  ")
		return enc.Encode(s)
	}
	at := func(t time.Time) string { return t.Local().Format("2006-01-02 15:04:05") }
	age := func(t time.Time) time.Duration { return time.Since(t).Round(time.Second) }
	if s.Running {
		fmt.Fprintf(w, "running   pid %d, %s, since %s\n", s.PID, s.Version, at(s.Started))
		if a := age(s.Updated); a > 90*time.Second {
			fmt.Fprintf(w, "WARNING   no sign of life for %s\n", a)
		}
	} else {
		fmt.Fprintf(w, "stopped   last seen %s\n", at(s.Updated))
	}
	fmt.Fprintf(w, "rules     %d, loaded %s\n", s.Rules, at(s.RulesLoaded))
	if s.RulesError != "" {
		fmt.Fprintf(w, "WARNING   the last change was rejected: %s\n", s.RulesError)
	}
	fmt.Fprintf(w, "messages  %d handled, %d failed, %d over a limit, %d waiting\n", s.Handled, s.Failed, s.Limited, s.Queued)
	for _, j := range s.Working {
		fmt.Fprintf(w, "working   %s %s from %s, for %s\n", j.Rule, j.ID, j.From, age(j.Since))
	}
	if f := s.LastFailure; f != nil {
		fmt.Fprintf(w, "failure   %s %s %s from %s: %s\n", at(f.At), f.Rule, f.ID, f.From, f.Error)
	}
	for _, p := range s.Positions {
		fmt.Fprintf(w, "position  %s/%d at %d, %d behind\n", p.Topic, p.Partition, p.Offset, p.Behind)
	}
	return nil
}
