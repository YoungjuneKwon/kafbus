package bus

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestNormalize(t *testing.T) {
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	msg := Message{To: []string{" bob ", "bob", "", "carol"}, Text: "hi"}
	msg.Normalize("alice.claude", now)
	if msg.From != "alice.claude" {
		t.Fatalf("from = %q", msg.From)
	}
	if msg.ID == "" || msg.ThreadID != msg.ID {
		t.Fatalf("id/thread = %q %q", msg.ID, msg.ThreadID)
	}
	if msg.TS != Timestamp("2026-01-02T03:04:05Z") {
		t.Fatalf("ts = %q", msg.TS)
	}
	if len(msg.To) != 2 || msg.To[0] != "bob" || msg.To[1] != "carol" {
		t.Fatalf("to = %v", msg.To)
	}
	if msg.Kind != "text" {
		t.Fatalf("kind = %q", msg.Kind)
	}

	// an explicit identity is overwritten
	msg2 := Message{From: "spoofed.endpoint", To: []string{"bob"}, Text: "x", ThreadID: "t-1", Kind: "note"}
	msg2.Normalize("alice.claude", now)
	if msg2.From != "alice.claude" {
		t.Fatalf("from was not forced: %q", msg2.From)
	}
	if msg2.ThreadID != "t-1" || msg2.Kind != "note" {
		t.Fatalf("existing values were overwritten")
	}
}

func TestAddressing(t *testing.T) {
	for _, to := range []string{"*", "all"} {
		msg := Message{To: []string{to}}
		if !msg.IsBroadcast() || !msg.AddressedTo("any.endpoint") {
			t.Fatalf("%q is not a broadcast", to)
		}
	}
	direct := Message{To: []string{"bob.sandbox"}}
	if direct.IsBroadcast() || !direct.AddressedTo("bob.sandbox") || direct.AddressedTo("carol.reader") {
		t.Fatalf("direct addressing is wrong")
	}
}

func TestValidate(t *testing.T) {
	if err := (&Message{To: []string{"a"}, Text: "x"}).Validate(); err == nil {
		t.Fatalf("message without from accepted")
	}
	if err := (&Message{From: "a", Text: "x"}).Validate(); err == nil {
		t.Fatalf("message without to accepted")
	}
	if err := (&Message{From: "a", To: []string{"b"}, Text: strings.Repeat("x", MaxTextBytes+1)}).Validate(); err == nil {
		t.Fatalf("oversized message accepted")
	}
	if err := (&Message{From: "a", To: []string{"b"}, Text: "x"}).Validate(); err != nil {
		t.Fatalf("valid message rejected: %v", err)
	}
}

func TestTimestampParsing(t *testing.T) {
	cases := map[string]string{
		`"2026-01-02T03:04:05Z"`: "2026-01-02T03:04:05Z",
		`1767323045`:             "2026-01-02T03:04:05Z",
		`1767323045.5`:           "2026-01-02T03:04:05.5Z",
	}
	for in, want := range cases {
		var ts Timestamp
		if err := json.Unmarshal([]byte(in), &ts); err != nil {
			t.Fatalf("parse %s: %v", in, err)
		}
		if string(ts) != want {
			t.Fatalf("parse %s = %q, want %q", in, ts, want)
		}
	}
	var empty Timestamp
	if err := json.Unmarshal([]byte(`"null"`), &empty); err != nil {
		t.Fatalf("null string: %v", err)
	}
	var object Timestamp
	if err := json.Unmarshal([]byte(`{}`), &object); err == nil {
		t.Fatalf("object accepted as a timestamp")
	}
	out, err := json.Marshal(Timestamp("2026-01-02T03:04:05Z"))
	if err != nil || string(out) != `"2026-01-02T03:04:05Z"` {
		t.Fatalf("marshal = %s %v", out, err)
	}
}

func TestRoundTrip(t *testing.T) {
	msg := Message{ID: "msg_1", TS: "2026-01-02T03:04:05Z", From: "alice", To: []string{"bob"}, Text: "hi", ThreadID: "t"}
	data, err := MarshalMessage(&msg)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	back, err := UnmarshalMessage(data)
	if err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if back.ID != msg.ID || back.Text != "hi" || back.From != "alice" {
		t.Fatalf("round trip = %+v", back)
	}
	if _, err := UnmarshalMessage([]byte(`{"from":"","to":["a"]}`)); err == nil {
		t.Fatalf("invalid message accepted")
	}
}

func TestHelpers(t *testing.T) {
	if got := GroupFor("", "alice.claude"); got != "ai-bus-alice.claude" {
		t.Fatalf("group = %q", got)
	}
	if got := GroupFor("grp-", "bob"); got != "grp-bob" {
		t.Fatalf("group = %q", got)
	}
	if NewID() == NewID() {
		t.Fatalf("ids repeat")
	}
	if len(NewSecret(24)) != 24 {
		t.Fatalf("secret length is wrong")
	}
}
