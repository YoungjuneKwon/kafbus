// Package auth implements requester tokens, the token map and the self-written
// OAuth 2.1 authorization server used by the MCP entrance.
package auth

import (
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path"
	"sort"
	"strings"
	"sync/atomic"
)

// Actions a token may be allowed to perform.
const (
	ActionPublish   = "publish"
	ActionReceive   = "receive"
	ActionBroadcast = "broadcast"
)

// Entry is one token map record.
type Entry struct {
	// Token is the plaintext requester token. Exactly one of Token and
	// TokenSHA256 must be set.
	Token string `json:"token,omitempty"`
	// TokenSHA256 is the hex SHA-256 of the requester token.
	TokenSHA256 string `json:"token_sha256,omitempty"`
	// Endpoint is the bus identity the token acts as.
	Endpoint string `json:"endpoint"`
	// AllowedTopics is a list of glob patterns.  When empty the gateway's
	// default topic is used.
	AllowedTopics []string `json:"allowed_topics,omitempty"`
	// AllowedActions lists publish, receive and broadcast.
	AllowedActions []string `json:"allowed_actions,omitempty"`
	// Note is free-form operator text, e.g. who the token belongs to.
	Note string `json:"note,omitempty"`

	tokenHash string
	actions   map[string]bool
}

// Document is the JSON shape of a token map file.
type Document struct {
	Version int     `json:"version,omitempty"`
	Tokens  []Entry `json:"tokens"`
}

// TokenMap is a loaded, immutable token map.
type TokenMap struct {
	byHash  map[string]*Entry
	ordered []*Entry
}

// ErrBadTokenMap marks a malformed token map.
var ErrBadTokenMap = errors.New("invalid token map")

// ParseTokenMap parses a token map document. Both the object form
// ({"tokens": [...]}) and a bare array are accepted.
func ParseTokenMap(data []byte) (*TokenMap, error) {
	trimmed := strings.TrimSpace(string(data))
	if trimmed == "" {
		return nil, fmt.Errorf("%w: empty document", ErrBadTokenMap)
	}
	var doc Document
	if err := json.Unmarshal(data, &doc); err != nil {
		if err2 := json.Unmarshal(data, &doc.Tokens); err2 != nil {
			return nil, fmt.Errorf("%w: %v", ErrBadTokenMap, errors.New("document is not valid token map JSON"))
		}
	}
	if len(doc.Tokens) == 0 {
		return nil, fmt.Errorf("%w: no tokens", ErrBadTokenMap)
	}
	tm := &TokenMap{byHash: make(map[string]*Entry, len(doc.Tokens))}
	for i := range doc.Tokens {
		e := doc.Tokens[i]
		e.Endpoint = strings.TrimSpace(e.Endpoint)
		if e.Endpoint == "" {
			return nil, fmt.Errorf("%w: token %d has no endpoint", ErrBadTokenMap, i+1)
		}
		if strings.ContainsAny(e.Endpoint, " \t/") {
			return nil, fmt.Errorf("%w: endpoint %q must not contain spaces or slashes", ErrBadTokenMap, e.Endpoint)
		}
		switch {
		case e.Token != "" && e.TokenSHA256 != "":
			return nil, fmt.Errorf("%w: endpoint %q must use either token or token_sha256", ErrBadTokenMap, e.Endpoint)
		case e.Token != "":
			e.tokenHash = hashToken(e.Token)
		case e.TokenSHA256 != "":
			h := strings.ToLower(strings.TrimSpace(e.TokenSHA256))
			if len(h) != 64 {
				return nil, fmt.Errorf("%w: endpoint %q has an invalid token_sha256", ErrBadTokenMap, e.Endpoint)
			}
			if _, err := hex.DecodeString(h); err != nil {
				return nil, fmt.Errorf("%w: endpoint %q has an invalid token_sha256", ErrBadTokenMap, e.Endpoint)
			}
			e.tokenHash = h
		default:
			return nil, fmt.Errorf("%w: endpoint %q has neither token nor token_sha256", ErrBadTokenMap, e.Endpoint)
		}
		if _, dup := tm.byHash[e.tokenHash]; dup {
			return nil, fmt.Errorf("%w: duplicate token for endpoint %q", ErrBadTokenMap, e.Endpoint)
		}
		e.actions = map[string]bool{}
		for _, a := range e.AllowedActions {
			a = strings.ToLower(strings.TrimSpace(a))
			switch a {
			case ActionPublish, ActionReceive, ActionBroadcast:
				e.actions[a] = true
			case "*", "all":
				e.actions[ActionPublish] = true
				e.actions[ActionReceive] = true
				e.actions[ActionBroadcast] = true
			case "":
			default:
				return nil, fmt.Errorf("%w: endpoint %q has unsupported action %q", ErrBadTokenMap, e.Endpoint, a)
			}
		}
		if len(e.AllowedActions) == 0 {
			// A token with no explicit actions may publish and receive but
			// not broadcast.
			e.actions[ActionPublish] = true
			e.actions[ActionReceive] = true
		}
		entry := e
		tm.byHash[e.tokenHash] = &entry
		tm.ordered = append(tm.ordered, &entry)
	}
	return tm, nil
}

// hashToken returns the hex SHA-256 of a token.
func hashToken(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

// Lookup returns the entry matching a requester token.
func (t *TokenMap) Lookup(token string) (*Entry, bool) {
	if t == nil || token == "" {
		return nil, false
	}
	h := hashToken(token)
	e, ok := t.byHash[h]
	if !ok {
		return nil, false
	}
	// Constant-time confirmation of the match (defence in depth; the map
	// lookup itself is not timing safe).
	if subtle.ConstantTimeCompare([]byte(h), []byte(e.tokenHash)) != 1 {
		return nil, false
	}
	return e, true
}

// EntryForEndpoint returns the entry that defines the permissions of an
// endpoint, which is how an OAuth access token obtains its scope.
func (t *TokenMap) EntryForEndpoint(endpoint string) (*Entry, bool) {
	if t == nil {
		return nil, false
	}
	for _, e := range t.ordered {
		if e.Endpoint == endpoint {
			return e, true
		}
	}
	return nil, false
}

// Entries returns the entries in file order.
func (t *TokenMap) Entries() []*Entry {
	if t == nil {
		return nil
	}
	out := make([]*Entry, len(t.ordered))
	copy(out, t.ordered)
	return out
}

// Endpoints returns the sorted list of endpoints. It is only used by operators
// and tests; it is never exposed on an unauthenticated path.
func (t *TokenMap) Endpoints() []string {
	out := make([]string, 0, len(t.ordered))
	for _, e := range t.ordered {
		out = append(out, e.Endpoint)
	}
	sort.Strings(out)
	return out
}

// Secrets returns the plaintext tokens so that they can be registered with the
// log masker.
func (t *TokenMap) Secrets() []string {
	out := make([]string, 0, len(t.ordered))
	for _, e := range t.ordered {
		if e.Token != "" {
			out = append(out, e.Token)
		}
	}
	return out
}

// AllowsAction reports whether the entry may perform the action.
func (e *Entry) AllowsAction(action string) bool {
	if e == nil {
		return false
	}
	return e.actions[action]
}

// AllowsTopic reports whether the entry may use the topic. When the entry has
// no allowed topics, the gateway default topic is allowed.
func (e *Entry) AllowsTopic(topic, defaultTopic string) bool {
	if e == nil {
		return false
	}
	if len(e.AllowedTopics) == 0 {
		return topic == defaultTopic
	}
	for _, pattern := range e.AllowedTopics {
		pattern = strings.TrimSpace(pattern)
		if pattern == "" {
			continue
		}
		if pattern == topic {
			return true
		}
		if ok, err := path.Match(pattern, topic); err == nil && ok {
			return true
		}
	}
	return false
}

// Store holds the current token map and can reload it from its source.
type Store struct {
	path    string
	inline  string
	current atomic.Pointer[TokenMap]
}

// LoadStore loads a token map from a file path or from an inline document.
func LoadStore(pathOrEmpty, inline string) (*Store, error) {
	s := &Store{path: pathOrEmpty, inline: inline}
	if err := s.Reload(); err != nil {
		return nil, err
	}
	return s, nil
}

// Reload re-reads the token map and swaps it in atomically.
func (s *Store) Reload() error {
	var (
		tm  *TokenMap
		err error
	)
	if strings.TrimSpace(s.inline) != "" {
		tm, err = ParseTokenMap([]byte(s.inline))
	} else {
		var data []byte
		data, err = os.ReadFile(s.path)
		if err != nil {
			return fmt.Errorf("cannot read token map file: %w", err)
		}
		tm, err = ParseTokenMap(data)
	}
	if err != nil {
		return err
	}
	s.current.Store(tm)
	return nil
}

// Get returns the current token map.
func (s *Store) Get() *TokenMap { return s.current.Load() }
