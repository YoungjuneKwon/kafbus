package server

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/YoungjuneKwon/kafbus/internal/auth"
	"github.com/YoungjuneKwon/kafbus/internal/bus"
)

// errorBody is the JSON shape of every API error. It never contains a secret.
type errorBody struct {
	OK    bool      `json:"ok"`
	Error apiDetail `json:"error"`
}

type apiDetail struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	b, err := json.Marshal(v)
	if err != nil {
		writeAPIError(w, http.StatusInternalServerError, "internal", "cannot encode response")
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_, _ = w.Write(append(b, '\n'))
}

func writeAPIError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, errorBody{OK: false, Error: apiDetail{Code: code, Message: message}})
}

func formatSeconds(d time.Duration) string {
	s := int(d / time.Second)
	if d%time.Second != 0 {
		s++
	}
	if s < 1 {
		s = 1
	}
	return strconv.Itoa(s)
}

// decodeJSON reads a JSON body with the configured size limit.
func (s *Server) decodeJSON(w http.ResponseWriter, r *http.Request, dst any) bool {
	defer func() { _, _ = io.Copy(io.Discard, r.Body) }()
	r.Body = http.MaxBytesReader(w, r.Body, s.cfg.MaxBodyBytes)
	dec := json.NewDecoder(r.Body)
	if err := dec.Decode(dst); err != nil {
		if strings.Contains(err.Error(), "request body too large") {
			writeAPIError(w, http.StatusRequestEntityTooLarge, "body_too_large",
				fmt.Sprintf("request body exceeds %d bytes", s.cfg.MaxBodyBytes))
			return false
		}
		writeAPIError(w, http.StatusBadRequest, "bad_request", "request body must be a JSON object")
		return false
	}
	return true
}

// stringList accepts a string or a list of strings.
type stringList []string

// UnmarshalJSON implements json.Unmarshaler.
func (l *stringList) UnmarshalJSON(b []byte) error {
	trimmed := strings.TrimSpace(string(b))
	if trimmed == "" || trimmed == "null" {
		*l = nil
		return nil
	}
	if trimmed[0] == '[' {
		var out []string
		if err := json.Unmarshal(b, &out); err != nil {
			return errors.New("must be a string or an array of strings")
		}
		*l = out
		return nil
	}
	var single string
	if err := json.Unmarshal(b, &single); err != nil {
		return errors.New("must be a string or an array of strings")
	}
	*l = strings.Split(single, ",")
	return nil
}

// waitSpec accepts "30s", 30 or 30.5 as a wait duration.
type waitSpec string

// UnmarshalJSON implements json.Unmarshaler.
func (w *waitSpec) UnmarshalJSON(b []byte) error {
	trimmed := strings.TrimSpace(string(b))
	if trimmed == "" || trimmed == "null" {
		*w = ""
		return nil
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(b, &s); err != nil {
			return err
		}
		*w = waitSpec(s)
		return nil
	}
	var n float64
	if err := json.Unmarshal(b, &n); err != nil {
		return errors.New("must be a duration string or a number of seconds")
	}
	*w = waitSpec(strconv.FormatFloat(n, 'f', -1, 64) + "s")
	return nil
}

func (w waitSpec) String() string { return string(w) }

// topicAllowed reports whether the gateway configuration and the token entry
// both allow the topic (GW-MSG-5, GW-AUTH-3).
func (s *Server) topicAllowed(entry *auth.Entry, topic string) (bool, string) {
	if !matchTopicPattern(s.cfg.TopicPattern, topic) {
		return false, "topic is outside the gateway topic pattern"
	}
	if !entry.AllowsTopic(topic, s.cfg.Topic) {
		return false, "token is not allowed to use this topic"
	}
	return true, ""
}

// resolveTopic returns the topic for the request after validation.
func (s *Server) resolveTopic(entry *auth.Entry, requested string) (string, string) {
	topic := strings.TrimSpace(requested)
	if topic == "" {
		topic = s.cfg.Topic
	}
	if strings.ContainsAny(topic, " \t\r\n") {
		return "", "topic must not contain whitespace"
	}
	if ok, reason := s.topicAllowed(entry, topic); !ok {
		return "", reason
	}
	return topic, ""
}

// matchTopicPattern matches a topic against a glob pattern.
func matchTopicPattern(pattern, topic string) bool {
	if pattern == "" || pattern == "*" {
		return true
	}
	if pattern == topic {
		return true
	}
	ok, err := path.Match(pattern, topic)
	return err == nil && ok
}

// boundedWait clamps a requested wait to the configured maximum (GW-REST-3).
func (s *Server) boundedWait(d time.Duration) time.Duration {
	if d <= 0 {
		return 0
	}
	if d > s.cfg.WaitMax {
		return s.cfg.WaitMax
	}
	return d
}

// busError maps a bus failure to an HTTP response.
func (s *Server) busError(w http.ResponseWriter, err error) {
	if err == nil {
		return
	}
	s.log.Error("message bus error", "error", err.Error())
	if errors.Is(err, bus.ErrBrokerUnavailable) {
		writeAPIError(w, http.StatusServiceUnavailable, "bus_unavailable", "message bus is unavailable")
		return
	}
	writeAPIError(w, http.StatusBadGateway, "bus_error", "message bus request failed")
}
