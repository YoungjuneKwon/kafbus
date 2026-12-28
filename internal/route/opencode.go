package route

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// Opencode talks to an opencode server.
type Opencode struct{ URL string }

func (o *Opencode) call(ctx context.Context, method, path string, in, out any) error {
	var body io.Reader
	if in != nil {
		b, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, strings.TrimRight(o.URL, "/")+path, body)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		var op *net.OpError
		if errors.As(err, &op) && op.Op == "dial" {
			return fmt.Errorf("opencode: %w", err) // never reached the server
		}
		return maybeDone{fmt.Errorf("opencode: %w", err)}
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
	switch {
	case resp.StatusCode >= 500:
		return maybeDone{fmt.Errorf("opencode: HTTP %d: %s", resp.StatusCode, tail(string(b), 500))}
	case resp.StatusCode >= 400:
		return fmt.Errorf("opencode: HTTP %d: %s", resp.StatusCode, tail(string(b), 500))
	case err != nil:
		return maybeDone{fmt.Errorf("opencode: %w", err)}
	case out == nil || len(b) == 0:
		return nil
	}
	if err := json.Unmarshal(b, out); err != nil {
		return maybeDone{fmt.Errorf("opencode: %w", err)}
	}
	return nil
}

// List returns titled top-level sessions updated since the given time.
func (o *Opencode) List(ctx context.Context, since time.Time) ([]*Session, error) {
	q := url.Values{"roots": {"true"}, "limit": {"10000"}, "start": {fmt.Sprint(since.UnixMilli())}}
	var raw []struct {
		ID, Title, Directory string
		ParentID             string
		Time                 struct{ Created, Updated, Archived int64 }
	}
	// /session only covers the project the server was started in, the
	// experimental listing covers all of them.
	if err := o.call(ctx, "GET", "/experimental/session?"+q.Encode(), nil, &raw); err != nil {
		if isMaybeDone(err) || ctx.Err() != nil {
			return nil, err
		}
		raw = nil
		if err := o.call(ctx, "GET", "/session?"+q.Encode(), nil, &raw); err != nil {
			return nil, err
		}
	}
	busy := map[string]any{}
	_ = o.call(ctx, "GET", "/session/status", nil, &busy)
	var out []*Session
	for _, r := range raw {
		active := time.UnixMilli(r.Time.Updated)
		// opencode does not say who wrote a title, only its placeholder is
		// recognisable.
		if r.ParentID != "" || r.Time.Archived != 0 || active.Before(since) || strings.HasPrefix(r.Title, "New session - ") || r.Title == "" {
			continue
		}
		_, running := busy[r.ID]
		out = append(out, &Session{ID: r.ID, Title: r.Title, titles: []string{r.Title}, Cwd: r.Directory,
			Running: running, Created: time.UnixMilli(r.Time.Created), Active: active})
	}
	return out, nil
}

type ocParts struct {
	Info struct {
		Error any `json:"error"`
	} `json:"info"`
	Parts []struct{ Type, Text string } `json:"parts"`
}

func (p *ocParts) text() string {
	var out []string
	for _, x := range p.Parts {
		if x.Type == "text" && x.Text != "" {
			out = append(out, x.Text)
		}
	}
	return strings.TrimSpace(strings.Join(out, "\n"))
}

// HasKeyword searches the messages of a session.
func (o *Opencode) HasKeyword(ctx context.Context, s *Session, p Pattern) (bool, error) {
	var msgs []ocParts
	if err := o.call(ctx, "GET", "/session/"+url.PathEscape(s.ID)+"/message", nil, &msgs); err != nil {
		return false, err
	}
	for _, m := range msgs {
		if p.Contains(m.text()) {
			return true, nil
		}
	}
	return false, nil
}

// Create opens a session.
func (o *Opencode) Create(ctx context.Context, title, cwd string) (*Session, error) {
	path := "/session"
	if cwd != "" {
		path += "?" + url.Values{"directory": {cwd}}.Encode()
	}
	var r struct{ ID string }
	if err := o.call(ctx, "POST", path, map[string]any{"title": title}, &r); err != nil {
		return nil, err
	}
	return &Session{ID: r.ID, Title: title, Cwd: cwd}, nil
}

// Send posts a prompt. With wait it returns the answer.
func (o *Opencode) Send(ctx context.Context, s *Session, a *AgentStep, prompt string, wait bool) (string, error) {
	body := map[string]any{"parts": []any{map[string]any{"type": "text", "text": prompt}}}
	if p, m, ok := strings.Cut(a.Model, "/"); ok {
		body["model"] = map[string]any{"providerID": p, "modelID": m}
	}
	if a.Agent != "" {
		body["agent"] = a.Agent
	}
	base := "/session/" + url.PathEscape(s.ID)
	if !wait {
		return "", o.call(ctx, "POST", base+"/prompt_async", body, nil)
	}
	var r ocParts
	if err := o.call(ctx, "POST", base+"/message", body, &r); err != nil {
		return "", err
	}
	if r.Info.Error != nil {
		b, _ := json.Marshal(r.Info.Error)
		return "", maybeDone{fmt.Errorf("opencode: %s", tail(string(b), 1000))}
	}
	return r.text(), nil
}
