// Package redact provides secret masking for logs and error messages.
//
// Secrets are registered once at start-up (url hash key, requester tokens,
// Kafka passwords, OAuth client secrets). Every string that leaves the process
// through a log record is passed through a masker so that a secret can never
// appear verbatim in a log line or an error message (URL-3, GW-REST-5,
// NFR-3).
package redact

import (
	"context"
	"log/slog"
	"sort"
	"strings"
	"sync"
)

// Mask is the text that replaces a secret.
const Mask = "***"

// Registry holds the secrets that must be masked. It is safe for concurrent
// use.
type Registry struct {
	mu      sync.RWMutex
	secrets []string
}

// NewRegistry returns an empty registry.
func NewRegistry() *Registry { return &Registry{} }

// Add registers a secret value. Empty and very short values are ignored so
// that masking cannot mangle ordinary text.
func (r *Registry) Add(secret string) {
	if len(secret) < 4 {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.secrets = append(r.secrets, secret)
	sort.Slice(r.secrets, func(i, j int) bool { return len(r.secrets[i]) > len(r.secrets[j]) })
}

// Secrets returns the number of registered secrets. It is only used by tests.
func (r *Registry) Secrets() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.secrets)
}

// String replaces every registered secret in s with Mask.
func (r *Registry) String(s string) string {
	if s == "" || r == nil {
		return s
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	for _, secret := range r.secrets {
		if strings.Contains(s, secret) {
			s = strings.ReplaceAll(s, secret, Mask)
		}
	}
	return s
}

// Error masks a secret inside an error message without losing the wrapped
// error chain.
func (r *Registry) Error(err error) error {
	if err == nil || r == nil {
		return nil
	}
	masked := r.String(err.Error())
	if masked == err.Error() {
		return err
	}
	return maskedError{msg: masked, err: err}
}

type maskedError struct {
	msg string
	err error
}

func (e maskedError) Error() string { return e.msg }
func (e maskedError) Unwrap() error { return e.err }

// Handler wraps a slog.Handler so that every string attribute, group and the
// message itself are masked.
type Handler struct {
	next slog.Handler
	reg  *Registry
}

// NewHandler returns a masking handler around next.
func NewHandler(next slog.Handler, reg *Registry) *Handler {
	return &Handler{next: next, reg: reg}
}

// Enabled implements slog.Handler.
func (h *Handler) Enabled(ctx context.Context, l slog.Level) bool { return h.next.Enabled(ctx, l) }

// Handle implements slog.Handler.
func (h *Handler) Handle(ctx context.Context, rec slog.Record) error {
	out := slog.NewRecord(rec.Time, rec.Level, h.reg.String(rec.Message), rec.PC)
	rec.Attrs(func(a slog.Attr) bool {
		out.AddAttrs(h.attr(a))
		return true
	})
	return h.next.Handle(ctx, out)
}

// WithAttrs implements slog.Handler.
func (h *Handler) WithAttrs(attrs []slog.Attr) slog.Handler {
	masked := make([]slog.Attr, 0, len(attrs))
	for _, a := range attrs {
		masked = append(masked, h.attr(a))
	}
	return &Handler{next: h.next.WithAttrs(masked), reg: h.reg}
}

// WithGroup implements slog.Handler.
func (h *Handler) WithGroup(name string) slog.Handler {
	return &Handler{next: h.next.WithGroup(name), reg: h.reg}
}

func (h *Handler) attr(a slog.Attr) slog.Attr {
	switch a.Value.Kind() {
	case slog.KindString:
		return slog.String(a.Key, h.reg.String(a.Value.String()))
	case slog.KindGroup:
		group := a.Value.Group()
		masked := make([]any, 0, len(group))
		for _, ga := range group {
			masked = append(masked, h.attr(ga))
		}
		return slog.Group(a.Key, masked...)
	case slog.KindAny:
		if err, ok := a.Value.Any().(error); ok {
			return slog.String(a.Key, h.reg.String(err.Error()))
		}
		return a
	default:
		return a
	}
}
