package route

import (
	"context"
	"fmt"
	"io"
	"sort"
	"time"

	"github.com/YoungjuneKwon/kafbus/internal/bus"
)

const defaultWithin = 14 * 24 * time.Hour

// finder is what a session store has to offer.
type finder interface {
	list(ctx context.Context, since time.Time) ([]*Session, error)
	hasKeyword(ctx context.Context, s *Session, p Pattern) (bool, error)
}

type claudeFinder struct{ c *Claude }

func (f claudeFinder) list(ctx context.Context, since time.Time) ([]*Session, error) {
	return f.c.List(since)
}
func (f claudeFinder) hasKeyword(_ context.Context, s *Session, p Pattern) (bool, error) {
	return f.c.HasKeyword(s, p)
}

type opencodeFinder struct{ o *Opencode }

func (f opencodeFinder) list(ctx context.Context, since time.Time) ([]*Session, error) {
	return f.o.List(ctx, since)
}
func (f opencodeFinder) hasKeyword(ctx context.Context, s *Session, p Pattern) (bool, error) {
	return f.o.HasKeyword(ctx, s, p)
}

func renderPatterns(ts []*Tmpl, env map[string]any) (Patterns, error) {
	var out Patterns
	for _, t := range ts {
		v, err := t.render(env)
		if err != nil {
			return nil, err
		}
		p, err := parsePattern(v)
		if err != nil {
			return nil, fmt.Errorf("session pattern %q: %w", t.src, err)
		}
		out = append(out, p)
	}
	return out, nil
}

// find returns every session the selector describes, most recently active
// first.
func (s *Selector) find(ctx context.Context, f finder, env map[string]any) ([]*Session, error) {
	titles, err := renderPatterns(s.Title, env)
	if err != nil {
		return nil, err
	}
	words, err := renderPatterns(s.Keywords, env)
	if err != nil {
		return nil, err
	}
	all, err := f.list(ctx, time.Now().Add(-s.Within.or(defaultWithin)))
	if err != nil {
		return nil, err
	}
	var out []*Session
	for _, c := range all {
		if (s.State == "running" && !c.Running) || (s.State == "stopped" && c.Running) ||
			(len(s.Cwd) > 0 && !s.Cwd.match(c.Cwd)) {
			continue
		}
		if n := s.Not; n != nil {
			// A session whose title cannot be verified fails a title exclusion.
			if n.Cwd.match(c.Cwd) || (len(n.Title) > 0 && c.unverified) {
				continue
			}
			bad := false
			for _, t := range c.titles {
				bad = bad || n.Title.contains(t)
			}
			if bad {
				continue
			}
		}
		ok := len(titles) > 0 && titles.contains(c.Title)
		if len(words) > 0 && (s.Match == "all") == ok || len(titles) == 0 {
			if ok, err = anyKeyword(ctx, f, c, words); err != nil {
				return nil, err
			}
		}
		if ok && s.Not != nil {
			bad, err := anyKeyword(ctx, f, c, s.Not.Keywords)
			if err != nil {
				return nil, err
			}
			ok = !bad
		}
		if ok {
			out = append(out, c)
		}
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].Active.After(out[j].Active) })
	return out, nil
}

func anyKeyword(ctx context.Context, f finder, s *Session, words Patterns) (bool, error) {
	for _, w := range words {
		if ok, err := f.hasKeyword(ctx, s, w); err != nil || ok {
			return ok, err
		}
	}
	return false, nil
}

// choose applies on_many to a list ordered by last activity.
func (s *Selector) choose(found []*Session) []*Session {
	if len(found) < 2 {
		return found
	}
	byCreated := append([]*Session{}, found...)
	sort.SliceStable(byCreated, func(i, j int) bool { return byCreated[i].Created.Before(byCreated[j].Created) })
	switch s.OnMany {
	case "all":
		return found
	case "latest_active":
		return found[:1]
	case "newest":
		return byCreated[len(byCreated)-1:]
	case "oldest":
		return byCreated[:1]
	}
	return nil
}

// Explain prints what every session selector finds right now.
func Explain(ctx context.Context, w io.Writer, rules []*Rule, c *Claude, o *Opencode) error {
	var walk func(r *Rule, steps []*Step) error
	walk = func(r *Rule, steps []*Step) error {
		for _, s := range steps {
			if err := walk(r, append(append([]*Step{}, s.Steps...), s.Parallel...)); err != nil {
				return err
			}
			a, f, kind := s.Claude, finder(claudeFinder{c}), "claude"
			if a == nil {
				a, f, kind = s.Opencode, opencodeFinder{o}, "opencode"
			}
			if a == nil {
				continue
			}
			targets := []string(r.When.Endpoint)
			for _, p := range r.When.To {
				targets = append(targets, p.src)
			}
			if len(targets) == 0 {
				targets = []string{""}
			}
			for _, t := range targets {
				run := &run{rule: r, msg: &bus.Message{}, target: t}
				found, err := a.Session.find(ctx, f, run.env())
				if err != nil {
					fmt.Fprintf(w, "%s [%s] %s: %v\n", r.Name, t, kind, err)
					continue
				}
				chosen := map[*Session]bool{}
				for _, s := range a.Session.choose(found) {
					chosen[s] = true
				}
				fmt.Fprintf(w, "%s [%s] %s: %d found, on_many=%s\n", r.Name, t, kind, len(found), a.Session.OnMany)
				for _, s := range found {
					mark := " "
					if chosen[s] {
						mark = "*"
					}
					fmt.Fprintf(w, "  %s %s  %q  running=%t active=%s created=%s\n", mark, s.ID, s.Title, s.Running,
						s.Active.Format(time.RFC3339), s.Created.Format(time.RFC3339))
				}
			}
		}
		return nil
	}
	for _, r := range rules {
		if err := walk(r, append(append([]*Step{}, r.Do...), r.OnError...)); err != nil {
			return err
		}
	}
	return nil
}
