// Package bus defines the message format shared by the gateway, the kafbus CLI
// and the existing ai_bus.py bridges, and the Kafka bus abstraction.
package bus

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// BroadcastAll and BroadcastAllWord are the two accepted broadcast targets.
// A message addressed to either of them is delivered to every endpoint.
const (
	BroadcastAll     = "*"
	BroadcastAllWord = "all"
)

// DefaultTopic is used when no topic is configured.
const DefaultTopic = "ai.bus.v1"

// MaxTextBytes bounds the text of a single message.
const MaxTextBytes = 512 * 1024

// Timestamp is the "ts" field of a message. It marshals as an RFC 3339 string
// with nanosecond precision, and it also accepts a numeric unix timestamp when
// reading messages produced by other tools.
type Timestamp string

func (t Timestamp) String() string { return string(t) }

// MarshalJSON implements json.Marshaler.
func (t Timestamp) MarshalJSON() ([]byte, error) { return json.Marshal(string(t)) }

// UnmarshalJSON implements json.Unmarshaler.
func (t *Timestamp) UnmarshalJSON(b []byte) error {
	s := strings.TrimSpace(string(b))
	if s == "" || s == "null" {
		*t = ""
		return nil
	}
	if s[0] == '"' {
		var str string
		if err := json.Unmarshal(b, &str); err != nil {
			return err
		}
		*t = Timestamp(str)
		return nil
	}
	f, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return fmt.Errorf("ts must be an RFC 3339 string or a unix timestamp")
	}
	sec := int64(f)
	nsec := int64((f - float64(sec)) * 1e9)
	*t = Timestamp(time.Unix(sec, nsec).UTC().Format(time.RFC3339Nano))
	return nil
}

// Message is the wire format of the bus. It is compatible with the JSON format
// used by ai_bus.py.
type Message struct {
	ID        string         `json:"id"`
	TS        Timestamp      `json:"ts"`
	From      string         `json:"from"`
	To        []string       `json:"to"`
	Kind      string         `json:"kind,omitempty"`
	Text      string         `json:"text"`
	ThreadID  string         `json:"thread_id,omitempty"`
	ReplyTo   string         `json:"reply_to,omitempty"`
	InReplyTo string         `json:"in_reply_to,omitempty"`
	Meta      map[string]any `json:"meta,omitempty"`
}

// Validate reports whether the message carries the fields that the format
// requires of a decoded message.
func (m *Message) Validate() error {
	if m.From == "" {
		return errors.New("message is missing \"from\"")
	}
	if len(m.To) == 0 {
		return errors.New("message is missing \"to\"")
	}
	if len(m.Text) > MaxTextBytes {
		return fmt.Errorf("message text exceeds %d bytes", MaxTextBytes)
	}
	return nil
}

// Normalize fills the fields that a sender may leave empty and forces the
// sender identity. The gateway always calls this with the endpoint bound to the
// requester token so that "from" cannot be spoofed (GW-MSG-2).
func (m *Message) Normalize(from string, now time.Time) {
	if m.ID == "" {
		m.ID = NewID()
	}
	if m.TS == "" {
		m.TS = Timestamp(now.UTC().Format(time.RFC3339Nano))
	}
	m.From = from
	if m.Kind == "" {
		m.Kind = "text"
	}
	m.To = NormalizeTargets(m.To)
	if m.ThreadID == "" {
		m.ThreadID = m.ID
	}
}

// NormalizeTargets trims, de-duplicates and keeps the order of targets.
func NormalizeTargets(to []string) []string {
	out := make([]string, 0, len(to))
	seen := make(map[string]struct{}, len(to))
	for _, t := range to {
		t = strings.TrimSpace(t)
		if t == "" {
			continue
		}
		if _, ok := seen[t]; ok {
			continue
		}
		seen[t] = struct{}{}
		out = append(out, t)
	}
	return out
}

// IsBroadcast reports whether any target is a broadcast target.
func (m *Message) IsBroadcast() bool { return ContainsBroadcast(m.To) }

// ContainsBroadcast reports whether the target list contains a broadcast.
func ContainsBroadcast(to []string) bool {
	for _, t := range to {
		if t == BroadcastAll || t == BroadcastAllWord {
			return true
		}
	}
	return false
}

// AddressedTo reports whether the message is meant for the given endpoint.
// Broadcast messages are addressed to every endpoint.
func (m *Message) AddressedTo(endpoint string) bool {
	if m.IsBroadcast() {
		return true
	}
	for _, t := range m.To {
		if t == endpoint {
			return true
		}
	}
	return false
}

// NewID returns a random message identifier.
func NewID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "msg_" + strconv.FormatInt(time.Now().UnixNano(), 36)
	}
	return "msg_" + hex.EncodeToString(b[:])
}

// NewSecret returns a URL-safe random secret with n bytes of entropy.
func NewSecret(n int) string {
	const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		return strconv.FormatInt(time.Now().UnixNano(), 36)
	}
	for i := range b {
		b[i] = alphabet[int(b[i])%len(alphabet)]
	}
	return string(b)
}
