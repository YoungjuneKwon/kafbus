package redact

import (
	"bytes"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"
)

func TestStringAndError(t *testing.T) {
	reg := NewRegistry()
	reg.Add("secret-token-value")
	reg.Add("hash-key-value")
	reg.Add("ab") // too short, ignored

	if got := reg.String("token=secret-token-value path=/hash-key-value/v1"); strings.Contains(got, "secret-token-value") || strings.Contains(got, "hash-key-value") {
		t.Fatalf("string not masked: %s", got)
	}
	if got := reg.String("nothing to do"); got != "nothing to do" {
		t.Fatalf("changed clean text: %s", got)
	}
	if reg.Secrets() != 2 {
		t.Fatalf("secrets = %d", reg.Secrets())
	}

	err := reg.Error(errors.New("connect with secret-token-value failed"))
	if strings.Contains(err.Error(), "secret-token-value") {
		t.Fatalf("error not masked: %v", err)
	}
	if !strings.Contains(err.Error(), Mask) {
		t.Fatalf("mask missing: %v", err)
	}
	// the chain is preserved
	wrapped := reg.Error(errors.Join(errors.New("secret-token-value"), errors.New("other")))
	if wrapped == nil || strings.Contains(wrapped.Error(), "secret-token-value") {
		t.Fatalf("wrapped error not masked: %v", wrapped)
	}
	if reg.Error(nil) != nil {
		t.Fatalf("nil error became non-nil")
	}
}

func TestHandlerMasksAttributes(t *testing.T) {
	var buf bytes.Buffer
	reg := NewRegistry()
	reg.Add("super-secret-token")
	logger := slog.New(NewHandler(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}), reg))

	logger.Info("request with super-secret-token",
		"token", "super-secret-token",
		"path", "/hash/super-secret-token/v1",
		"error", errors.New("bad super-secret-token"),
		slog.Group("nested", "value", "super-secret-token"),
	)
	out := buf.String()
	if strings.Contains(out, "super-secret-token") {
		t.Fatalf("log leaked a secret: %s", out)
	}
	var parsed map[string]any
	if err := json.Unmarshal(buf.Bytes(), &parsed); err != nil {
		t.Fatalf("log is not JSON: %v", err)
	}
	if parsed["msg"] != "request with "+Mask {
		t.Fatalf("message not masked: %v", parsed["msg"])
	}

	// WithAttrs and WithGroup keep masking
	buf.Reset()
	child := logger.With("static", "super-secret-token").WithGroup("grp")
	child.Warn("hello", "dynamic", "super-secret-token")
	if out := buf.String(); strings.Contains(out, "super-secret-token") {
		t.Fatalf("child logger leaked a secret: %s", out)
	}
}
