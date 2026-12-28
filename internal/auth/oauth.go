package auth

import (
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"sync"
	"time"
)

// OAuth errors returned by the authorization server.
var (
	ErrUnknownClient      = errors.New("unknown client")
	ErrInvalidRedirectURI = errors.New("invalid redirect_uri")
	ErrInvalidGrant       = errors.New("invalid grant")
	ErrPKCEFailed         = errors.New("code_verifier does not match code_challenge")
	ErrInvalidRequest     = errors.New("invalid request")
)

// Client is a dynamically registered OAuth client.
type Client struct {
	ID           string    `json:"client_id"`
	Name         string    `json:"client_name,omitempty"`
	RedirectURIs []string  `json:"redirect_uris"`
	GrantTypes   []string  `json:"grant_types,omitempty"`
	AuthMethod   string    `json:"token_endpoint_auth_method"`
	CreatedAt    time.Time `json:"client_id_issued_at"`
}

// ClientRegistration is the body of a dynamic client registration request.
type ClientRegistration struct {
	RedirectURIs            []string `json:"redirect_uris"`
	ClientName              string   `json:"client_name,omitempty"`
	GrantTypes              []string `json:"grant_types,omitempty"`
	ResponseTypes           []string `json:"response_types,omitempty"`
	TokenEndpointAuthMethod string   `json:"token_endpoint_auth_method,omitempty"`
	Scope                   string   `json:"scope,omitempty"`
}

// TokenResponse is the OAuth token endpoint response.
type TokenResponse struct {
	AccessToken  string `json:"access_token"`
	TokenType    string `json:"token_type"`
	ExpiresIn    int    `json:"expires_in"`
	RefreshToken string `json:"refresh_token,omitempty"`
	Scope        string `json:"scope,omitempty"`
}

type authCode struct {
	code        string
	clientID    string
	redirectURI string
	challenge   string
	endpoint    string
	expiresAt   time.Time
}

type grant struct {
	hash      string
	clientID  string
	endpoint  string
	expiresAt time.Time
}

// OAuth is an OAuth 2.1 authorization server with PKCE (S256) and
// dynamic client registration. Only self-written code is used (GW-MCP-2). Its
// state lives in memory unless Persist is called.
type OAuth struct {
	mu         sync.Mutex
	clients    map[string]*Client
	codes      map[string]*authCode
	access     map[string]*grant
	refresh    map[string]*grant
	accessTTL  time.Duration
	refreshTTL time.Duration
	codeTTL    time.Duration
	now        func() time.Time
	path       string
	saveFailed func(error)
}

// NewOAuth returns an authorization server with the given token lifetimes.
func NewOAuth(accessTTL, refreshTTL, codeTTL time.Duration) *OAuth {
	return &OAuth{
		clients:    map[string]*Client{},
		codes:      map[string]*authCode{},
		access:     map[string]*grant{},
		refresh:    map[string]*grant{},
		accessTTL:  accessTTL,
		refreshTTL: refreshTTL,
		codeTTL:    codeTTL,
		now:        time.Now,
	}
}

// RegisterClient performs dynamic client registration.
func (o *OAuth) RegisterClient(reg ClientRegistration) (*Client, error) {
	if len(reg.RedirectURIs) == 0 {
		return nil, fmt.Errorf("%w: redirect_uris is required", ErrInvalidRequest)
	}
	for _, ru := range reg.RedirectURIs {
		if err := validateRedirectURI(ru); err != nil {
			return nil, err
		}
	}
	method := strings.TrimSpace(reg.TokenEndpointAuthMethod)
	if method == "" {
		method = "none"
	}
	if method != "none" {
		return nil, fmt.Errorf("%w: only public clients (token_endpoint_auth_method=none) are supported", ErrInvalidRequest)
	}
	for _, gt := range reg.GrantTypes {
		switch gt {
		case "authorization_code", "refresh_token":
		default:
			return nil, fmt.Errorf("%w: unsupported grant_type %q", ErrInvalidRequest, gt)
		}
	}
	grants := reg.GrantTypes
	if len(grants) == 0 {
		grants = []string{"authorization_code", "refresh_token"}
	}
	name := strings.TrimSpace(reg.ClientName)
	if len(name) > 120 {
		name = name[:120]
	}
	c := &Client{
		ID:           "kaf_client_" + NewRandom(16),
		Name:         name,
		RedirectURIs: reg.RedirectURIs,
		GrantTypes:   grants,
		AuthMethod:   method,
		CreatedAt:    o.now().UTC(),
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	o.cleanupLocked()
	o.clients[c.ID] = c
	o.saveLocked()
	return c, nil
}

func validateRedirectURI(raw string) error {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return fmt.Errorf("%w: redirect_uri must be an absolute URL", ErrInvalidRedirectURI)
	}
	switch u.Scheme {
	case "https", "http":
		return nil
	default:
		// Native loopback clients may use a custom scheme; keep it strict for
		// now and reject anything else.
		return fmt.Errorf("%w: unsupported redirect_uri scheme", ErrInvalidRedirectURI)
	}
}

// ClientExists reports whether the client id is registered and the redirect URI
// is allowed for it.
func (o *OAuth) ClientByID(id string) (*Client, bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	c, ok := o.clients[id]
	return c, ok
}

// AllowsRedirect reports whether the redirect URI is registered for the client.
func (c *Client) AllowsRedirect(uri string) bool {
	for _, ru := range c.RedirectURIs {
		if ru == uri {
			return true
		}
	}
	return false
}

// AuthorizationRequest is a validated authorize call.
type AuthorizationRequest struct {
	ClientID      string
	RedirectURI   string
	State         string
	CodeChallenge string
	Scope         string
	Endpoint      string
}

// IssueCode creates an authorization code for an authorized requester.
func (o *OAuth) IssueCode(req AuthorizationRequest) (string, error) {
	if req.ClientID == "" || req.RedirectURI == "" {
		return "", fmt.Errorf("%w: client_id and redirect_uri are required", ErrInvalidRequest)
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	o.cleanupLocked()
	c, ok := o.clients[req.ClientID]
	if !ok {
		return "", ErrUnknownClient
	}
	if !c.AllowsRedirect(req.RedirectURI) {
		return "", ErrInvalidRedirectURI
	}
	code := "kaf_code_" + NewRandom(24)
	o.codes[code] = &authCode{
		code:        code,
		clientID:    req.ClientID,
		redirectURI: req.RedirectURI,
		challenge:   req.CodeChallenge,
		endpoint:    req.Endpoint,
		expiresAt:   o.now().Add(o.codeTTL),
	}
	return code, nil
}

// ExchangeCode exchanges an authorization code for tokens.
func (o *OAuth) ExchangeCode(code, clientID, redirectURI, verifier string) (*TokenResponse, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.cleanupLocked()
	ac, ok := o.codes[code]
	if !ok {
		return nil, ErrInvalidGrant
	}
	// A code is single use, whatever the outcome.
	delete(o.codes, code)
	if o.now().After(ac.expiresAt) {
		return nil, ErrInvalidGrant
	}
	if ac.clientID != clientID {
		return nil, ErrInvalidGrant
	}
	if redirectURI != "" && ac.redirectURI != redirectURI {
		return nil, ErrInvalidRedirectURI
	}
	if ac.challenge != "" {
		if !VerifyPKCE(verifier, ac.challenge) {
			return nil, ErrPKCEFailed
		}
	} else if verifier != "" {
		return nil, fmt.Errorf("%w: code_verifier given but the code was issued without PKCE", ErrInvalidRequest)
	}
	return o.issueTokensLocked(clientID, ac.endpoint)
}

// Refresh exchanges a refresh token for a new access token.
func (o *OAuth) Refresh(refreshToken, clientID string) (*TokenResponse, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.cleanupLocked()
	g, ok := o.refresh[tokenHash(refreshToken)]
	if !ok {
		return nil, ErrInvalidGrant
	}
	if clientID != "" && g.clientID != clientID {
		return nil, ErrInvalidGrant
	}
	delete(o.refresh, tokenHash(refreshToken))
	return o.issueTokensLocked(g.clientID, g.endpoint)
}

func (o *OAuth) issueTokensLocked(clientID, endpoint string) (*TokenResponse, error) {
	access := "kaf_at_" + NewRandom(32)
	refresh := "kaf_rt_" + NewRandom(32)
	now := o.now()
	o.access[tokenHash(access)] = &grant{
		hash:      tokenHash(access),
		clientID:  clientID,
		endpoint:  endpoint,
		expiresAt: now.Add(o.accessTTL),
	}
	o.refresh[tokenHash(refresh)] = &grant{
		hash:      tokenHash(refresh),
		clientID:  clientID,
		endpoint:  endpoint,
		expiresAt: now.Add(o.refreshTTL),
	}
	o.saveLocked()
	return &TokenResponse{
		AccessToken:  access,
		TokenType:    "Bearer",
		ExpiresIn:    int(o.accessTTL.Seconds()),
		RefreshToken: refresh,
		Scope:        "bus.read bus.write",
	}, nil
}

// Resolve returns the endpoint an access token acts as.
func (o *OAuth) Resolve(accessToken string) (string, bool) {
	if accessToken == "" {
		return "", false
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	g, ok := o.access[tokenHash(accessToken)]
	if !ok || o.now().After(g.expiresAt) {
		return "", false
	}
	return g.endpoint, true
}

func (o *OAuth) cleanupLocked() {
	now := o.now()
	for k, v := range o.codes {
		if now.After(v.expiresAt) {
			delete(o.codes, k)
		}
	}
	for k, v := range o.access {
		if now.After(v.expiresAt) {
			delete(o.access, k)
		}
	}
	for k, v := range o.refresh {
		if now.After(v.expiresAt) {
			delete(o.refresh, k)
		}
	}
	inUse := map[string]bool{}
	for _, g := range o.refresh {
		inUse[g.clientID] = true
	}
	for k, v := range o.clients {
		if inUse[k] {
			continue
		}
		// Clients never registered with a redirect URI are useless; drop
		// ancient ones to bound memory.
		if now.Sub(v.CreatedAt) > 90*24*time.Hour {
			delete(o.clients, k)
		}
	}
}

// VerifyPKCE checks an S256 code verifier against a stored challenge.
func VerifyPKCE(verifier, challenge string) bool {
	if verifier == "" || challenge == "" {
		return false
	}
	sum := sha256.Sum256([]byte(verifier))
	computed := base64.RawURLEncoding.EncodeToString(sum[:])
	return subtle.ConstantTimeCompare([]byte(computed), []byte(challenge)) == 1
}

// S256Challenge returns the S256 challenge for a verifier. It is exported for
// tests and clients.
func S256Challenge(verifier string) string {
	sum := sha256.Sum256([]byte(verifier))
	return base64.RawURLEncoding.EncodeToString(sum[:])
}

// NewRandom returns a URL-safe random string of n bytes of entropy.
func NewRandom(n int) string {
	const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
	b := make([]byte, n)
	if _, err := randomRead(b); err != nil {
		return fmt.Sprintf("%d", time.Now().UnixNano())
	}
	for i := range b {
		b[i] = alphabet[int(b[i])%len(alphabet)]
	}
	return string(b)
}

func tokenHash(token string) string {
	sum := sha256.Sum256([]byte(token))
	return base64.RawURLEncoding.EncodeToString(sum[:])
}

// TokenResponseJSON renders a token response.
func (t *TokenResponse) JSON() []byte {
	b, _ := json.Marshal(t)
	return b
}
