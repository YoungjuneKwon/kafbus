// Package server implements the ai-bus gateway HTTP entrance: the hash-key
// routing, the REST API, the sandbox prompt page, the MCP entrance and the
// self-written OAuth authorization server.
package server

import (
	"crypto/subtle"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/YoungjuneKwon/kafbus/internal/auth"
	"github.com/YoungjuneKwon/kafbus/internal/bus"
	"github.com/YoungjuneKwon/kafbus/internal/config"
	"github.com/YoungjuneKwon/kafbus/internal/limiter"
	"github.com/YoungjuneKwon/kafbus/internal/proxy"
	"github.com/YoungjuneKwon/kafbus/internal/redact"
)

// Options configures a Server.
type Options struct {
	Config *config.Config
	Tokens *auth.Store
	// OAuth is created from the configuration when it is nil.
	OAuth    *auth.OAuth
	Bus      bus.Bus
	Logger   *slog.Logger
	Registry *redact.Registry
	Trusted  *proxy.List
	Version  string
}

// Server is the gateway HTTP handler.
type Server struct {
	cfg     *config.Config
	tokens  *auth.Store
	bus     bus.Bus
	log     *slog.Logger
	reg     *redact.Registry
	trusted *proxy.List
	oauth   *auth.OAuth
	limiter *limiter.Limiter
	locs    *locCache
	version string
	now     func() time.Time
}

// New builds a Server.
func New(opts Options) *Server {
	if opts.Logger == nil {
		opts.Logger = slog.New(slog.DiscardHandler)
	}
	if opts.Registry == nil {
		opts.Registry = redact.NewRegistry()
	}
	s := &Server{
		cfg:     opts.Config,
		tokens:  opts.Tokens,
		bus:     opts.Bus,
		log:     opts.Logger,
		reg:     opts.Registry,
		trusted: opts.Trusted,
		version: opts.Version,
		now:     time.Now,
		limiter: limiter.New(opts.Config.RateLimitRPS),
		locs:    newLocCache(6*time.Hour, 200000),
		oauth:   opts.OAuth,
	}
	if s.oauth == nil {
		s.oauth = auth.NewOAuth(
			opts.Config.OAuthAccessTokenTTL,
			opts.Config.OAuthRefreshTokenTTL,
			opts.Config.OAuthCodeTTL,
		)
	}
	return s
}

// OAuth exposes the authorization server (used by tests).
func (s *Server) OAuth() *auth.OAuth { return s.oauth }

// ServeHTTP implements http.Handler for every externally visible path.
//
// The root path, a path without the hash key, a path with a wrong hash key and
// an unknown path all produce the same 404 (URL-2).
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	start := s.now()
	info := proxy.Resolve(r, s.trusted, s.cfg.BasePath)

	// The proxy may or may not strip the base path before forwarding, so the
	// prefix is removed when present and ignored otherwise.
	path, _ := proxy.StripPrefix(r.URL.Path, info.Prefix)
	rest, ok := s.splitHash(path)
	if !ok {
		s.notFound(w, r, info, start)
		return
	}
	rec := &recorder{ResponseWriter: w, status: http.StatusOK}
	s.route(rec, r, rest, info)
	// The full path is logged; the redaction handler masks the hash key.
	s.accessLog(r, info, r.URL.Path, rec.status, s.now().Sub(start))
}

// splitHash validates the hash key segment and returns the remaining path.
func (s *Server) splitHash(path string) (string, bool) {
	if !strings.HasPrefix(path, "/") {
		return "", false
	}
	rest := strings.TrimPrefix(path, "/")
	var segment string
	if idx := strings.IndexByte(rest, '/'); idx >= 0 {
		segment, rest = rest[:idx], rest[idx:]
	} else {
		segment, rest = rest, "/"
	}
	if subtle.ConstantTimeCompare([]byte(segment), []byte(s.cfg.URLHashKey)) != 1 {
		return "", false
	}
	return rest, true
}

// route dispatches a request that reached the hash path.
func (s *Server) route(w http.ResponseWriter, r *http.Request, rest string, info proxy.Info) {
	switch rest {
	case "/v1/send":
		if r.Method != http.MethodPost {
			methodNotAllowed(w, "POST")
			return
		}
		s.handleSend(w, r, info)
	case "/v1/inbox":
		if r.Method != http.MethodGet && r.Method != http.MethodPost {
			methodNotAllowed(w, "GET, POST")
			return
		}
		s.handleInbox(w, r, info)
	case "/v1/ack":
		if r.Method != http.MethodPost {
			methodNotAllowed(w, "POST")
			return
		}
		s.handleAck(w, r, info)
	case "/v1/wait":
		if r.Method != http.MethodGet && r.Method != http.MethodPost {
			methodNotAllowed(w, "GET, POST")
			return
		}
		s.handleWait(w, r, info)
	case "/v1/health":
		if r.Method != http.MethodGet {
			methodNotAllowed(w, "GET")
			return
		}
		s.handleHealth(w, r, info)
	case "/v1/prompt":
		if r.Method != http.MethodGet && r.Method != http.MethodPost {
			methodNotAllowed(w, "GET, POST")
			return
		}
		s.handlePromptJSON(w, r, info)
	case "/prompt":
		if r.Method != http.MethodGet && r.Method != http.MethodPost {
			methodNotAllowed(w, "GET, POST")
			return
		}
		s.handlePromptPage(w, r, info)
	case "/mcp":
		if !s.cfg.MCPEnabled {
			s.notFound(w, r, info, s.now())
			return
		}
		if r.Method != http.MethodPost {
			methodNotAllowed(w, "POST")
			return
		}
		s.handleMCP(w, r, info)
	case "/oauth/register":
		if !s.cfg.MCPEnabled {
			s.notFound(w, r, info, s.now())
			return
		}
		if r.Method != http.MethodPost {
			methodNotAllowed(w, "POST")
			return
		}
		s.handleOAuthRegister(w, r, info)
	case "/oauth/authorize":
		if r.Method != http.MethodGet && r.Method != http.MethodPost {
			methodNotAllowed(w, "GET, POST")
			return
		}
		s.handleOAuthAuthorize(w, r, info)
	case "/oauth/token":
		if r.Method != http.MethodPost {
			methodNotAllowed(w, "POST")
			return
		}
		s.handleOAuthToken(w, r, info)
	case "/.well-known/oauth-authorization-server":
		s.handleAuthorizationServerMetadata(w, r, info)
	case "/.well-known/oauth-protected-resource":
		s.handleProtectedResourceMetadata(w, r, info)
	default:
		s.notFound(w, r, info, s.now())
	}
}

// notFound writes the single 404 response used for every invisible path.
func (s *Server) notFound(w http.ResponseWriter, r *http.Request, info proxy.Info, start time.Time) {
	writeNotFound(w)
	s.accessLog(r, info, r.URL.Path, http.StatusNotFound, s.now().Sub(start))
}

// writeNotFound writes the canonical 404 body and headers.
func writeNotFound(w http.ResponseWriter) {
	h := w.Header()
	h.Set("Content-Type", "text/plain; charset=utf-8")
	h.Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(http.StatusNotFound)
	_, _ = io.WriteString(w, "404 page not found\n")
}

func methodNotAllowed(w http.ResponseWriter, allow string) {
	w.Header().Set("Allow", allow)
	writeAPIError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
}

// accessLog writes one structured log line per request. The hash key is masked
// by the redaction handler (URL-3).
func (s *Server) accessLog(r *http.Request, info proxy.Info, path string, status int, d time.Duration) {
	attrs := []any{
		"method", r.Method,
		"path", path,
		"status", status,
		"duration_ms", d.Milliseconds(),
		"client_ip", info.ClientIP,
	}
	if info.Trusted {
		attrs = append(attrs, "via_proxy", true)
	}
	level := slog.LevelInfo
	switch {
	case status >= 500:
		level = slog.LevelError
	case status >= 400:
		level = slog.LevelWarn
	}
	s.log.Log(r.Context(), level, "request", attrs...)
}

// credential extracts the requester token from the request.
func credential(r *http.Request) string {
	if h := r.Header.Get("Authorization"); h != "" {
		if len(h) >= 7 && strings.EqualFold(h[:7], "bearer ") {
			return strings.TrimSpace(h[7:])
		}
	}
	if h := r.Header.Get("X-Kafbus-Token"); h != "" {
		return strings.TrimSpace(h)
	}
	return ""
}

// authenticate resolves a requester token or an OAuth access token to the token
// map entry the caller acts as.
func (s *Server) authenticate(r *http.Request) (*auth.Entry, bool) {
	return s.authenticateToken(credential(r))
}

// authenticateToken resolves a token or an OAuth access token to the token map
// entry the caller acts as.
func (s *Server) authenticateToken(tok string) (*auth.Entry, bool) {
	if tok == "" {
		return nil, false
	}
	tm := s.tokens.Get()
	if entry, ok := tm.Lookup(tok); ok {
		return entry, true
	}
	if endpoint, ok := s.oauth.Resolve(tok); ok {
		if entry, ok := tm.EntryForEndpoint(endpoint); ok {
			return entry, true
		}
	}
	return nil, false
}

// requireAuth authenticates and rate limits, writing the error response when
// the call must stop.
func (s *Server) requireAuth(w http.ResponseWriter, r *http.Request, info proxy.Info, action string) (*auth.Entry, bool) {
	entry, ok := s.authenticate(r)
	if !ok {
		s.unauthorized(w, r, info)
		return nil, false
	}
	if !entry.AllowsAction(action) {
		writeAPIError(w, http.StatusForbidden, "forbidden",
			"token is not allowed to perform this action")
		return nil, false
	}
	if ok, wait := s.limiter.Allow(entry.Endpoint); !ok {
		w.Header().Set("Retry-After", formatSeconds(wait))
		writeAPIError(w, http.StatusTooManyRequests, "rate_limited", "too many requests")
		return nil, false
	}
	return entry, true
}

func (s *Server) unauthorized(w http.ResponseWriter, r *http.Request, info proxy.Info) {
	if strings.HasSuffix(r.URL.Path, "/mcp") {
		w.Header().Set("WWW-Authenticate",
			`Bearer resource_metadata="`+s.hashURL(r, info)+`/.well-known/oauth-protected-resource"`)
	}
	writeAPIError(w, http.StatusUnauthorized, "unauthorized", "missing or invalid requester token")
}

// publicBase returns the external base URL of the gateway, including the
// configured base path but not the hash key.
func (s *Server) publicBase(r *http.Request, info proxy.Info) string {
	if s.cfg.PublicURL != "" {
		base := strings.TrimRight(s.cfg.PublicURL, "/")
		if s.cfg.BasePath != "" && !strings.HasSuffix(base, s.cfg.BasePath) {
			base += s.cfg.BasePath
		}
		return base
	}
	return info.Proto + "://" + info.Host + info.Prefix
}

// hashURL returns the external URL of the hash path.
func (s *Server) hashURL(r *http.Request, info proxy.Info) string {
	return s.publicBase(r, info) + "/" + s.cfg.URLHashKey
}

// recorder captures the status code for logging.
type recorder struct {
	http.ResponseWriter
	status int
	wrote  bool
}

func (rec *recorder) WriteHeader(status int) {
	if !rec.wrote {
		rec.status = status
		rec.wrote = true
	}
	rec.ResponseWriter.WriteHeader(status)
}

func (rec *recorder) Write(b []byte) (int, error) {
	rec.wrote = true
	return rec.ResponseWriter.Write(b)
}

// locCache remembers where a delivered message sat in Kafka so that ack can
// commit its position.
type locCache struct {
	mu  sync.Mutex
	m   map[string]locEntry
	ttl time.Duration
	max int
}

type locEntry struct {
	id        string
	endpoint  string
	topic     string
	partition int32
	offset    int64
	expires   time.Time
}

func newLocCache(ttl time.Duration, max int) *locCache {
	return &locCache{m: map[string]locEntry{}, ttl: ttl, max: max}
}

func (c *locCache) put(endpoint string, rec bus.Received, now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.m) >= c.max {
		c.pruneLocked(now)
		if len(c.m) >= c.max {
			// Drop an arbitrary entry; ack of that id will then be unknown.
			for k := range c.m {
				delete(c.m, k)
				break
			}
		}
	}
	c.m[rec.Message.ID] = locEntry{
		id:        rec.Message.ID,
		endpoint:  endpoint,
		topic:     rec.Topic,
		partition: rec.Partition,
		offset:    rec.Offset,
		expires:   now.Add(c.ttl),
	}
}

// locHit is a cached location together with the message id it belongs to.
type locHit struct {
	id  string
	loc locEntry
}

func (c *locCache) lookup(endpoint string, ids []string, now time.Time) ([]locHit, []string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	var found []locHit
	var unknown []string
	for _, id := range ids {
		e, ok := c.m[id]
		if !ok || e.endpoint != endpoint || now.After(e.expires) {
			unknown = append(unknown, id)
			continue
		}
		found = append(found, locHit{id: id, loc: e})
	}
	return found, unknown
}

func (c *locCache) pruneLocked(now time.Time) {
	for k, e := range c.m {
		if now.After(e.expires) {
			delete(c.m, k)
		}
	}
}
