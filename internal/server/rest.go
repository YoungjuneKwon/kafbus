package server

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/YoungjuneKwon/kafbus/internal/auth"
	"github.com/YoungjuneKwon/kafbus/internal/bus"
	"github.com/YoungjuneKwon/kafbus/internal/proxy"
)

// apiErr is an error that maps to a specific HTTP status and error code. It
// never carries a secret.
type apiErr struct {
	Status  int
	Code    string
	Message string
}

func (e *apiErr) Error() string { return e.Code + ": " + e.Message }

func errBadRequest(msg string) *apiErr {
	return &apiErr{Status: http.StatusBadRequest, Code: "bad_request", Message: msg}
}

func errForbidden(msg string) *apiErr {
	return &apiErr{Status: http.StatusForbidden, Code: "forbidden", Message: msg}
}

// writeErr writes whichever error kind was returned.
func (s *Server) writeErr(w http.ResponseWriter, err error) {
	var ae *apiErr
	if errors.As(err, &ae) {
		writeAPIError(w, ae.Status, ae.Code, ae.Message)
		return
	}
	s.busError(w, err)
}

// sendInput is the parsed form of a send request, shared by REST and MCP.
type sendInput struct {
	ID        string
	To        []string
	Text      string
	Kind      string
	ThreadID  string
	ReplyTo   string
	InReplyTo string
	Meta      map[string]any
	Topic     string
	Wait      time.Duration
}

// sendOutput is the result of a send.
type sendOutput struct {
	Message  bus.Message  `json:"message"`
	Topic    string       `json:"topic"`
	ThreadID string       `json:"thread_id"`
	Endpoint string       `json:"endpoint"`
	Reply    *bus.Message `json:"reply,omitempty"`
	WaitedMS int64        `json:"waited_ms"`
}

// opSend publishes one message and optionally waits for a reply on its thread.
func (s *Server) opSend(ctx context.Context, entry *auth.Entry, in sendInput) (*sendOutput, error) {
	if len(bus.NormalizeTargets(in.To)) == 0 {
		return nil, errBadRequest("\"to\" must name at least one endpoint")
	}
	if strings.TrimSpace(in.Text) == "" && strings.TrimSpace(in.Kind) == "" && len(in.Meta) == 0 {
		return nil, errBadRequest("\"text\" must not be empty")
	}
	if int64(len(in.Text)) > int64(s.cfg.MaxMessageBytes) {
		return nil, &apiErr{Status: http.StatusRequestEntityTooLarge, Code: "message_too_large",
			Message: "message text is larger than the configured maximum"}
	}
	topic, reason := s.resolveTopic(entry, in.Topic)
	if reason != "" {
		return nil, errForbidden(reason)
	}
	msg := bus.Message{
		ID:        strings.TrimSpace(in.ID),
		From:      entry.Endpoint, // forced: a client cannot spoof "from" (GW-MSG-2)
		To:        in.To,
		Kind:      strings.TrimSpace(in.Kind),
		Text:      in.Text,
		ThreadID:  strings.TrimSpace(in.ThreadID),
		ReplyTo:   strings.TrimSpace(in.ReplyTo),
		InReplyTo: strings.TrimSpace(in.InReplyTo),
		Meta:      in.Meta,
	}
	msg.Normalize(entry.Endpoint, s.now())
	if msg.IsBroadcast() && !entry.AllowsAction(auth.ActionBroadcast) {
		return nil, errForbidden("token is not allowed to broadcast")
	}
	if err := s.bus.Publish(ctx, topic, &msg); err != nil {
		return nil, err
	}
	out := &sendOutput{Message: msg, Topic: topic, ThreadID: msg.ThreadID, Endpoint: entry.Endpoint}
	s.log.Info("published message",
		"endpoint", entry.Endpoint, "topic", topic, "thread_id", msg.ThreadID,
		"to", strings.Join(msg.To, ","), "id", msg.ID)
	wait := s.boundedWait(in.Wait)
	if wait > 0 {
		started := s.now()
		reply, err := s.awaitReply(ctx, entry, topic, msg, wait)
		if err != nil {
			return nil, err
		}
		out.WaitedMS = s.now().Sub(started).Milliseconds()
		out.Reply = reply
	}
	return out, nil
}

// awaitReply waits for a message on the same thread from another endpoint.
func (s *Server) awaitReply(ctx context.Context, entry *auth.Entry, topic string, sent bus.Message, wait time.Duration) (*bus.Message, error) {
	received, err := s.bus.Fetch(ctx, bus.FetchRequest{
		Group:       bus.GroupFor(s.cfg.ConsumerGroupPrefix, entry.Endpoint),
		Topic:       topic,
		Max:         1,
		Wait:        wait,
		Blocking:    true,
		Ack:         false,
		StartLatest: strings.EqualFold(s.cfg.KafkaStartOffset, "latest"),
		Match: func(m bus.Message) bool {
			return m.ThreadID == sent.ThreadID &&
				m.From != sent.From &&
				m.AddressedTo(entry.Endpoint) &&
				m.ID != sent.ID
		},
	})
	if err != nil {
		return nil, err
	}
	if len(received) == 0 {
		return nil, nil
	}
	reply := received[0].Message
	return &reply, nil
}

// readInput is a parsed inbox or wait request.
type readInput struct {
	Topic    string
	ThreadID string
	Limit    int
	Ack      bool
	Wait     time.Duration
	// WaitGiven marks that the caller asked for a blocking read.
	Blocking bool
}

// readOutput is the result of an inbox or wait.
type readOutput struct {
	Endpoint string        `json:"endpoint"`
	Topic    string        `json:"topic"`
	Messages []bus.Message `json:"messages"`
	Count    int           `json:"count"`
	Acked    bool          `json:"acked"`
	Timeout  bool          `json:"timeout"`
}

// opRead returns unacknowledged messages for the caller's endpoint.
func (s *Server) opRead(ctx context.Context, entry *auth.Entry, in readInput) (*readOutput, error) {
	topic, reason := s.resolveTopic(entry, in.Topic)
	if reason != "" {
		return nil, errForbidden(reason)
	}
	limit := in.Limit
	if limit <= 0 || limit > s.cfg.MaxMessages {
		limit = s.cfg.MaxMessages
	}
	wait := s.boundedWait(in.Wait)
	threadID := strings.TrimSpace(in.ThreadID)
	started := s.now()
	received, err := s.bus.Fetch(ctx, bus.FetchRequest{
		Group:       bus.GroupFor(s.cfg.ConsumerGroupPrefix, entry.Endpoint),
		Topic:       topic,
		Max:         limit,
		Wait:        wait,
		Blocking:    in.Blocking,
		Ack:         in.Ack,
		StartLatest: strings.EqualFold(s.cfg.KafkaStartOffset, "latest"),
		Match: func(m bus.Message) bool {
			if !m.AddressedTo(entry.Endpoint) {
				return false
			}
			if threadID != "" && m.ThreadID != threadID {
				return false
			}
			return true
		},
	})
	if err != nil {
		return nil, err
	}
	messages := make([]bus.Message, 0, len(received))
	now := s.now()
	for _, rec := range received {
		messages = append(messages, rec.Message)
		s.locs.put(entry.Endpoint, rec, now)
	}
	out := &readOutput{
		Endpoint: entry.Endpoint,
		Topic:    topic,
		Messages: messages,
		Count:    len(messages),
		Acked:    in.Ack,
		Timeout:  in.Blocking && len(messages) == 0 && s.now().Sub(started) >= wait,
	}
	s.log.Info("delivered messages",
		"endpoint", entry.Endpoint, "topic", topic, "count", len(messages), "ack", in.Ack,
		"wait_ms", wait.Milliseconds())
	return out, nil
}

// ackInput is a parsed ack request.
type ackInput struct {
	Topic string
	IDs   []string
	All   bool
}

// ackOutput is the result of an ack.
type ackOutput struct {
	Endpoint string   `json:"endpoint"`
	Topic    string   `json:"topic"`
	Count    int      `json:"count"`
	Acked    []string `json:"acked"`
	Unknown  []string `json:"unknown,omitempty"`
	All      bool     `json:"all"`
}

// opAck advances the read position of the caller's endpoint.
func (s *Server) opAck(ctx context.Context, entry *auth.Entry, in ackInput) (*ackOutput, error) {
	topic, reason := s.resolveTopic(entry, in.Topic)
	if reason != "" {
		return nil, errForbidden(reason)
	}
	group := bus.GroupFor(s.cfg.ConsumerGroupPrefix, entry.Endpoint)
	now := s.now()
	if in.All {
		offsets, err := s.bus.EndOffsets(ctx, topic)
		if err != nil {
			return nil, err
		}
		if err := s.bus.Commit(ctx, group, topic, offsets); err != nil {
			return nil, err
		}
		s.log.Info("acknowledged all messages", "endpoint", entry.Endpoint, "topic", topic)
		return &ackOutput{Endpoint: entry.Endpoint, Topic: topic, All: true}, nil
	}
	if len(in.IDs) == 0 {
		return nil, errBadRequest("give \"ids\" or \"all\": true")
	}
	entries, unknown := s.locs.lookup(entry.Endpoint, in.IDs, now)
	if len(entries) == 0 {
		return nil, &apiErr{Status: http.StatusBadRequest, Code: "unknown_ids",
			Message: "none of the given message ids were delivered to this endpoint by this gateway instance"}
	}
	offsets := map[int32]int64{}
	acked := make([]string, 0, len(entries))
	for _, hit := range entries {
		if hit.loc.topic != topic {
			continue
		}
		next := hit.loc.offset + 1
		if cur, ok := offsets[hit.loc.partition]; !ok || next > cur {
			offsets[hit.loc.partition] = next
		}
		acked = append(acked, hit.id)
	}
	if len(acked) == 0 {
		return nil, errBadRequest("none of the given message ids belong to this topic")
	}
	if err := s.bus.Commit(ctx, group, topic, offsets); err != nil {
		return nil, err
	}
	s.log.Info("acknowledged messages", "endpoint", entry.Endpoint, "topic", topic, "count", len(acked))
	return &ackOutput{Endpoint: entry.Endpoint, Topic: topic, Count: len(acked), Acked: acked, Unknown: unknown}, nil
}

// --- HTTP handlers -------------------------------------------------------

// sendRequest is the body of POST /<hash>/v1/send.
type sendRequest struct {
	ID        string         `json:"id"`
	To        stringList     `json:"to"`
	Text      string         `json:"text"`
	Kind      string         `json:"kind"`
	ThreadID  string         `json:"thread_id"`
	ReplyTo   string         `json:"reply_to"`
	InReplyTo string         `json:"in_reply_to"`
	Meta      map[string]any `json:"meta"`
	Topic     string         `json:"topic"`
	Wait      waitSpec       `json:"wait"`
	From      string         `json:"from"`
}

// ackRequest is the body of POST /<hash>/v1/ack.
type ackRequest struct {
	IDs   stringList `json:"ids"`
	All   bool       `json:"all"`
	Topic string     `json:"topic"`
}

type sendResponse struct {
	OK bool `json:"ok"`
	sendOutput
}

func (s *Server) handleSend(w http.ResponseWriter, r *http.Request, info proxy.Info) {
	entry, ok := s.requireAuth(w, r, info, auth.ActionPublish)
	if !ok {
		return
	}
	var req sendRequest
	if !s.decodeJSON(w, r, &req) {
		return
	}
	out, err := s.opSend(r.Context(), entry, sendInput{
		ID:        req.ID,
		To:        req.To,
		Text:      req.Text,
		Kind:      req.Kind,
		ThreadID:  req.ThreadID,
		ReplyTo:   req.ReplyTo,
		InReplyTo: req.InReplyTo,
		Meta:      req.Meta,
		Topic:     req.Topic,
		Wait:      parseWait(req.Wait.String(), 0),
	})
	if err != nil {
		s.writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, sendResponse{OK: true, sendOutput: *out})
}

func (s *Server) handleInbox(w http.ResponseWriter, r *http.Request, info proxy.Info) {
	s.handleRead(w, r, info, false)
}

func (s *Server) handleWait(w http.ResponseWriter, r *http.Request, info proxy.Info) {
	s.handleRead(w, r, info, true)
}

// readQuery carries the parameters of an inbox or wait call.
type readQuery struct {
	Ack      bool
	AckGiven bool
	Limit    int
	ThreadID string
	Topic    string
	Wait     string
}

// parseReadQuery reads inbox and wait parameters from the query and body.
func (s *Server) parseReadQuery(w http.ResponseWriter, r *http.Request, body *readBody) (readQuery, bool) {
	q := readQuery{}
	values := r.URL.Query()
	q.Topic = values.Get("topic")
	q.ThreadID = values.Get("thread_id")
	if body != nil {
		if q.Topic == "" {
			q.Topic = body.Topic
		}
		if q.ThreadID == "" {
			q.ThreadID = body.ThreadID
		}
		if body.Ack != nil {
			q.Ack = *body.Ack
			q.AckGiven = true
		}
		q.Limit = body.Limit
		q.Wait = firstNonEmpty(body.Timeout.String(), body.Wait.String())
	}
	if v := values.Get("ack"); v != "" {
		b, err := parseBool(v)
		if err != nil {
			writeAPIError(w, http.StatusBadRequest, "bad_request", "\"ack\" must be true or false")
			return q, false
		}
		q.Ack = b
		q.AckGiven = true
	}
	if v := values.Get("limit"); v != "" {
		n, err := parsePositiveInt(v)
		if err != nil {
			writeAPIError(w, http.StatusBadRequest, "bad_request", "\"limit\" must be a positive integer")
			return q, false
		}
		q.Limit = n
	}
	if v := firstNonEmpty(values.Get("timeout"), values.Get("wait")); v != "" {
		q.Wait = v
	}
	return q, true
}

// readBody is the JSON body accepted by inbox and wait.
type readBody struct {
	Ack      *bool    `json:"ack"`
	Limit    int      `json:"limit"`
	ThreadID string   `json:"thread_id"`
	Topic    string   `json:"topic"`
	Wait     waitSpec `json:"wait"`
	Timeout  waitSpec `json:"timeout"`
}

func (s *Server) handleRead(w http.ResponseWriter, r *http.Request, info proxy.Info, isWait bool) {
	entry, ok := s.requireAuth(w, r, info, auth.ActionReceive)
	if !ok {
		return
	}
	var body *readBody
	if r.Method == http.MethodPost && r.ContentLength > 0 {
		var parsed readBody
		if !s.decodeJSON(w, r, &parsed) {
			return
		}
		body = &parsed
	}
	q, ok := s.parseReadQuery(w, r, body)
	if !ok {
		return
	}
	var wait time.Duration
	if isWait {
		wait = parseWait(q.Wait, s.cfg.WaitDefault)
	} else {
		wait = parseWait(q.Wait, s.cfg.InboxPollWindow)
	}
	out, err := s.opRead(r.Context(), entry, readInput{
		Topic:    q.Topic,
		ThreadID: q.ThreadID,
		Limit:    q.Limit,
		Ack:      q.Ack,
		Wait:     wait,
		Blocking: isWait,
	})
	if err != nil {
		s.writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, struct {
		OK bool `json:"ok"`
		readOutput
	}{OK: true, readOutput: *out})
}

func (s *Server) handleAck(w http.ResponseWriter, r *http.Request, info proxy.Info) {
	entry, ok := s.requireAuth(w, r, info, auth.ActionReceive)
	if !ok {
		return
	}
	var req ackRequest
	if !s.decodeJSON(w, r, &req) {
		return
	}
	out, err := s.opAck(r.Context(), entry, ackInput{Topic: req.Topic, IDs: req.IDs, All: req.All})
	if err != nil {
		s.writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, struct {
		OK bool `json:"ok"`
		ackOutput
	}{OK: true, ackOutput: *out})
}

type healthResponse struct {
	OK       bool   `json:"ok"`
	Status   string `json:"status"`
	Endpoint string `json:"endpoint"`
	Topic    string `json:"topic"`
	Bus      string `json:"bus"`
	Version  string `json:"version"`
	Time     string `json:"time"`
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request, info proxy.Info) {
	entry, ok := s.requireAuth(w, r, info, auth.ActionReceive)
	if !ok {
		return
	}
	resp := healthResponse{
		OK:       true,
		Status:   "ok",
		Endpoint: entry.Endpoint,
		Topic:    s.cfg.Topic,
		Bus:      "ok",
		Version:  s.version,
		Time:     s.now().UTC().Format(time.RFC3339),
	}
	ctx, cancel := contextWithTimeout(r, 5*time.Second)
	defer cancel()
	if err := s.bus.Health(ctx); err != nil {
		s.log.Error("health check failed", "error", err.Error())
		resp.OK = false
		resp.Status = "degraded"
		resp.Bus = "unavailable"
		writeJSON(w, http.StatusServiceUnavailable, resp)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}
