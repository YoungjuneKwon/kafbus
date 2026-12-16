package server

import (
	"encoding/json"
	"errors"
	"net/http"
	"strings"

	"github.com/YoungjuneKwon/kafbus/internal/auth"
	"github.com/YoungjuneKwon/kafbus/internal/proxy"
)

// rpcRequest is a JSON-RPC 2.0 request or notification.
type rpcRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type rpcResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  any             `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

// MCP JSON-RPC error codes.
const (
	rpcParseError     = -32700
	rpcInvalidRequest = -32600
	rpcMethodNotFound = -32601
	rpcInvalidParams  = -32602
	rpcInternalError  = -32603
)

// mcpProtocolVersion is the version announced by initialize when the client
// does not request one.
const mcpProtocolVersion = "2025-06-18"

// handleMCP serves the MCP entrance (POST /<hash>/mcp).
func (s *Server) handleMCP(w http.ResponseWriter, r *http.Request, info proxy.Info) {
	entry, ok := s.authenticate(r)
	if !ok {
		s.unauthorized(w, r, info)
		return
	}
	if ok, wait := s.limiter.Allow(entry.Endpoint); !ok {
		w.Header().Set("Retry-After", formatSeconds(wait))
		writeAPIError(w, http.StatusTooManyRequests, "rate_limited", "too many requests")
		return
	}
	var req rpcRequest
	if !s.decodeJSON(w, r, &req) {
		return
	}
	isNotification := len(req.ID) == 0 || string(req.ID) == "null"
	if strings.HasPrefix(req.Method, "notifications/") {
		w.WriteHeader(http.StatusAccepted)
		return
	}
	switch req.Method {
	case "initialize":
		s.writeRPC(w, req.ID, s.initializeResult(req.Params), nil)
	case "ping":
		s.writeRPC(w, req.ID, map[string]any{}, nil)
	case "tools/list":
		s.writeRPC(w, req.ID, map[string]any{"tools": mcpTools()}, nil)
	case "resources/list":
		s.writeRPC(w, req.ID, map[string]any{"resources": []any{}}, nil)
	case "prompts/list":
		s.writeRPC(w, req.ID, map[string]any{"prompts": []any{}}, nil)
	case "tools/call":
		result, rerr := s.callTool(r, entry, req.Params)
		if isNotification {
			w.WriteHeader(http.StatusAccepted)
			return
		}
		s.writeRPC(w, req.ID, result, rerr)
	default:
		if isNotification {
			w.WriteHeader(http.StatusAccepted)
			return
		}
		s.writeRPC(w, req.ID, nil, &rpcError{Code: rpcMethodNotFound, Message: "method not found: " + req.Method})
	}
}

func (s *Server) writeRPC(w http.ResponseWriter, id json.RawMessage, result any, rerr *rpcError) {
	if len(id) == 0 {
		id = json.RawMessage("null")
	}
	resp := rpcResponse{JSONRPC: "2.0", ID: id, Result: result, Error: rerr}
	if rerr != nil {
		resp.Result = nil
	}
	writeJSON(w, http.StatusOK, resp)
}

// initializeResult builds the response of the initialize request.
func (s *Server) initializeResult(params json.RawMessage) map[string]any {
	version := mcpProtocolVersion
	var p struct {
		ProtocolVersion string `json:"protocolVersion"`
	}
	if len(params) > 0 {
		if err := json.Unmarshal(params, &p); err == nil && strings.TrimSpace(p.ProtocolVersion) != "" {
			version = strings.TrimSpace(p.ProtocolVersion)
		}
	}
	return map[string]any{
		"protocolVersion": version,
		"capabilities": map[string]any{
			"tools": map[string]any{"listChanged": false},
		},
		"serverInfo": map[string]any{
			"name":    "kafbus",
			"version": s.version,
		},
		"instructions": "Shared Kafka message bus on topic " + s.cfg.Topic + ". " +
			"Tools: send, inbox, ack, wait. Your identity is the endpoint bound to your token; " +
			"inbox and wait do not remove messages until you ack them.",
	}
}

// mcpTools returns the tool catalogue.
func mcpTools() []map[string]any {
	return []map[string]any{
		{
			"name":        "send",
			"description": "Publish one message to the bus. The sender identity is forced to the endpoint of your token.",
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"to":          map[string]any{"type": "array", "items": map[string]any{"type": "string"}, "description": "endpoints, or [\"*\"] to broadcast"},
					"text":        map[string]any{"type": "string", "description": "message text"},
					"kind":        map[string]any{"type": "string", "description": "message kind, default text"},
					"thread_id":   map[string]any{"type": "string", "description": "thread to post on; defaults to the new message id"},
					"reply_to":    map[string]any{"type": "string", "description": "optional message id this message replies to"},
					"in_reply_to": map[string]any{"type": "string", "description": "alias of reply_to"},
					"topic":       map[string]any{"type": "string", "description": "topic, defaults to the gateway topic"},
					"wait":        map[string]any{"type": "string", "description": "wait for a reply on the same thread, for example 30s"},
				},
				"required": []string{"to", "text"},
			},
		},
		{
			"name":        "inbox",
			"description": "Return unacknowledged messages addressed to your endpoint. Does not remove messages unless ack is true.",
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"ack":       map[string]any{"type": "boolean", "description": "advance the read position past returned messages"},
					"limit":     map[string]any{"type": "integer", "description": "maximum messages to return"},
					"thread_id": map[string]any{"type": "string", "description": "only messages on this thread"},
					"topic":     map[string]any{"type": "string", "description": "topic, defaults to the gateway topic"},
					"wait":      map[string]any{"type": "string", "description": "poll for up to this long"},
				},
			},
		},
		{
			"name":        "ack",
			"description": "Acknowledge messages by id, or every message with all.",
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"ids":   map[string]any{"type": "array", "items": map[string]any{"type": "string"}, "description": "message ids from inbox"},
					"all":   map[string]any{"type": "boolean", "description": "acknowledge every message currently on the topic"},
					"topic": map[string]any{"type": "string", "description": "topic, defaults to the gateway topic"},
				},
			},
		},
		{
			"name":        "wait",
			"description": "Wait up to a bounded time for new messages for your endpoint.",
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"timeout":   map[string]any{"type": "string", "description": "how long to wait, for example 45s"},
					"limit":     map[string]any{"type": "integer", "description": "maximum messages to return"},
					"ack":       map[string]any{"type": "boolean", "description": "advance the read position past returned messages"},
					"thread_id": map[string]any{"type": "string", "description": "only messages on this thread"},
					"topic":     map[string]any{"type": "string", "description": "topic, defaults to the gateway topic"},
				},
			},
		},
	}
}

// toolArguments is the argument set of every tool.
type toolArguments struct {
	To        []string       `json:"to"`
	Text      string         `json:"text"`
	Kind      string         `json:"kind"`
	ThreadID  string         `json:"thread_id"`
	ReplyTo   string         `json:"reply_to"`
	InReplyTo string         `json:"in_reply_to"`
	Meta      map[string]any `json:"meta"`
	Topic     string         `json:"topic"`
	Wait      waitSpec       `json:"wait"`
	Timeout   waitSpec       `json:"timeout"`
	Ack       *bool          `json:"ack"`
	Limit     int            `json:"limit"`
	IDs       []string       `json:"ids"`
	All       bool           `json:"all"`
}

// callTool executes a tools/call request.
func (s *Server) callTool(r *http.Request, entry *auth.Entry, params json.RawMessage) (any, *rpcError) {
	var call struct {
		Name      string          `json:"name"`
		Arguments json.RawMessage `json:"arguments"`
	}
	if len(params) == 0 {
		return nil, &rpcError{Code: rpcInvalidParams, Message: "tools/call requires params"}
	}
	if err := json.Unmarshal(params, &call); err != nil {
		return nil, &rpcError{Code: rpcInvalidParams, Message: "invalid tools/call params"}
	}
	var args toolArguments
	if len(call.Arguments) > 0 && string(call.Arguments) != "null" {
		dec := json.NewDecoder(strings.NewReader(string(call.Arguments)))
		dec.UseNumber()
		if err := dec.Decode(&args); err != nil {
			return nil, &rpcError{Code: rpcInvalidParams, Message: "invalid tool arguments"}
		}
	}
	ctx := r.Context()
	switch call.Name {
	case "send":
		if !entry.AllowsAction(auth.ActionPublish) {
			return toolError("your token is not allowed to publish"), nil
		}
		out, err := s.opSend(ctx, entry, sendInput{
			To: args.To, Text: args.Text, Kind: args.Kind, ThreadID: args.ThreadID,
			ReplyTo: args.ReplyTo, InReplyTo: args.InReplyTo, Meta: args.Meta,
			Topic: args.Topic, Wait: parseWait(args.Wait.String(), 0),
		})
		if err != nil {
			return s.toolErrFrom(err), nil
		}
		return toolJSON(out)
	case "inbox":
		if !entry.AllowsAction(auth.ActionReceive) {
			return toolError("your token is not allowed to receive"), nil
		}
		ack := args.Ack != nil && *args.Ack
		out, err := s.opRead(ctx, entry, readInput{
			Topic: args.Topic, ThreadID: args.ThreadID, Limit: args.Limit,
			Ack: ack, Wait: parseWait(args.Wait.String(), s.cfg.InboxPollWindow),
		})
		if err != nil {
			return s.toolErrFrom(err), nil
		}
		return toolJSON(out)
	case "wait":
		if !entry.AllowsAction(auth.ActionReceive) {
			return toolError("your token is not allowed to receive"), nil
		}
		ack := args.Ack != nil && *args.Ack
		out, err := s.opRead(ctx, entry, readInput{
			Topic: args.Topic, ThreadID: args.ThreadID, Limit: args.Limit,
			Ack: ack, Wait: parseWait(firstNonEmpty(args.Timeout.String(), args.Wait.String()), s.cfg.WaitDefault),
			Blocking: true,
		})
		if err != nil {
			return s.toolErrFrom(err), nil
		}
		return toolJSON(out)
	case "ack":
		if !entry.AllowsAction(auth.ActionReceive) {
			return toolError("your token is not allowed to receive"), nil
		}
		out, err := s.opAck(ctx, entry, ackInput{Topic: args.Topic, IDs: args.IDs, All: args.All})
		if err != nil {
			return s.toolErrFrom(err), nil
		}
		return toolJSON(out)
	default:
		return nil, &rpcError{Code: rpcInvalidParams, Message: "unknown tool: " + call.Name}
	}
}

// toolJSON renders a successful tool result.
func toolJSON(v any) (any, *rpcError) {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return nil, &rpcError{Code: rpcInternalError, Message: "cannot encode tool result"}
	}
	return map[string]any{
		"content": []map[string]any{{"type": "text", "text": string(b)}},
		"isError": false,
	}, nil
}

// toolError renders a failed tool result.
func toolError(message string) any {
	return map[string]any{
		"content": []map[string]any{{"type": "text", "text": message}},
		"isError": true,
	}
}

func (s *Server) toolErrFrom(err error) any {
	var ae *apiErr
	if errors.As(err, &ae) {
		return toolError(ae.Message)
	}
	s.log.Error("tool call failed", "error", err.Error())
	return toolError("the message bus request failed")
}
