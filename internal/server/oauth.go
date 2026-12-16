package server

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strings"

	htmltemplate "html/template"

	"github.com/YoungjuneKwon/kafbus/internal/auth"
	"github.com/YoungjuneKwon/kafbus/internal/proxy"
)

// handleOAuthRegister implements dynamic client registration
// (POST /<hash>/oauth/register).
func (s *Server) handleOAuthRegister(w http.ResponseWriter, r *http.Request, info proxy.Info) {
	if !s.cfg.MCPEnabled {
		s.notFound(w, r, info, s.now())
		return
	}
	var reg auth.ClientRegistration
	if !s.decodeJSON(w, r, &reg) {
		return
	}
	client, err := s.oauth.RegisterClient(reg)
	if err != nil {
		writeOAuthError(w, http.StatusBadRequest, "invalid_client_metadata", err.Error())
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{
		"client_id":                  client.ID,
		"client_id_issued_at":        client.CreatedAt.Unix(),
		"client_name":                client.Name,
		"redirect_uris":              client.RedirectURIs,
		"grant_types":                client.GrantTypes,
		"response_types":             []string{"code"},
		"token_endpoint_auth_method": client.AuthMethod,
	})
}

// authorizeParams are the OAuth authorize parameters.
type authorizeParams struct {
	ResponseType        string
	ClientID            string
	RedirectURI         string
	State               string
	CodeChallenge       string
	CodeChallengeMethod string
	Scope               string
	Resource            string
}

func parseAuthorizeParams(values url.Values) authorizeParams {
	return authorizeParams{
		ResponseType:        strings.TrimSpace(values.Get("response_type")),
		ClientID:            strings.TrimSpace(values.Get("client_id")),
		RedirectURI:         strings.TrimSpace(values.Get("redirect_uri")),
		State:               values.Get("state"),
		CodeChallenge:       strings.TrimSpace(values.Get("code_challenge")),
		CodeChallengeMethod: strings.TrimSpace(values.Get("code_challenge_method")),
		Scope:               strings.TrimSpace(values.Get("scope")),
		Resource:            strings.TrimSpace(values.Get("resource")),
	}
}

// validate checks the authorize parameters against the registered client.
func (s *Server) validateAuthorize(p authorizeParams) (*auth.Client, error) {
	if p.ClientID == "" {
		return nil, errors.New("client_id is required")
	}
	client, ok := s.oauth.ClientByID(p.ClientID)
	if !ok {
		return nil, auth.ErrUnknownClient
	}
	if p.RedirectURI == "" && len(client.RedirectURIs) == 1 {
		p.RedirectURI = client.RedirectURIs[0]
	}
	if !client.AllowsRedirect(p.RedirectURI) {
		return nil, auth.ErrInvalidRedirectURI
	}
	if p.ResponseType != "" && p.ResponseType != "code" {
		return nil, errors.New("only response_type=code is supported")
	}
	if p.CodeChallenge == "" {
		return nil, errors.New("a PKCE code_challenge is required")
	}
	if p.CodeChallengeMethod != "" && !strings.EqualFold(p.CodeChallengeMethod, "S256") {
		return nil, errors.New("only code_challenge_method=S256 is supported")
	}
	return client, nil
}

// authorizePageData is the data of the authorization form.
type authorizePageData struct {
	ClientName string
	Endpoint   string
	Error      string
	Hidden     []hiddenField
}

type hiddenField struct {
	Name  string
	Value string
}

// handleOAuthAuthorize serves the authorization endpoint
// (GET/POST /<hash>/oauth/authorize).
//
// The resource owner proves who they are with a requester token. A valid token
// in the Authorization header authorizes immediately; otherwise the user is
// asked for the token in an English form.
func (s *Server) handleOAuthAuthorize(w http.ResponseWriter, r *http.Request, info proxy.Info) {
	if !s.cfg.MCPEnabled {
		s.notFound(w, r, info, s.now())
		return
	}
	var params authorizeParams
	if r.Method == http.MethodPost {
		r.Body = http.MaxBytesReader(w, r.Body, s.cfg.MaxBodyBytes)
		if err := r.ParseForm(); err != nil {
			writeOAuthError(w, http.StatusBadRequest, "invalid_request", "cannot read the submitted form")
			return
		}
		params = parseAuthorizeParams(r.PostForm)
	} else {
		params = parseAuthorizeParams(r.URL.Query())
	}
	client, err := s.validateAuthorize(params)
	if err != nil {
		writeOAuthError(w, http.StatusBadRequest, "invalid_request", err.Error())
		return
	}
	token := credential(r)
	if token == "" && r.Method == http.MethodPost {
		token = strings.TrimSpace(r.PostFormValue("requester_token"))
	}
	entry, ok := s.authenticateToken(token)
	if !ok {
		status := http.StatusOK
		errMsg := ""
		if token != "" {
			status = http.StatusUnauthorized
			errMsg = "That token was not accepted."
		}
		s.writeAuthorizePage(w, status, authorizePageData{
			ClientName: client.Name,
			Error:      errMsg,
			Hidden: []hiddenField{
				{"response_type", "code"},
				{"client_id", params.ClientID},
				{"redirect_uri", params.RedirectURI},
				{"state", params.State},
				{"code_challenge", params.CodeChallenge},
				{"code_challenge_method", "S256"},
				{"scope", params.Scope},
			},
		})
		return
	}
	code, err := s.oauth.IssueCode(auth.AuthorizationRequest{
		ClientID:      params.ClientID,
		RedirectURI:   params.RedirectURI,
		State:         params.State,
		CodeChallenge: params.CodeChallenge,
		Scope:         params.Scope,
		Endpoint:      entry.Endpoint,
	})
	if err != nil {
		writeOAuthError(w, http.StatusBadRequest, "invalid_request", err.Error())
		return
	}
	target, err := url.Parse(params.RedirectURI)
	if err != nil {
		writeOAuthError(w, http.StatusBadRequest, "invalid_request", "redirect_uri is not a valid URL")
		return
	}
	query := target.Query()
	query.Set("code", code)
	if params.State != "" {
		query.Set("state", params.State)
	}
	target.RawQuery = query.Encode()
	s.log.Info("issued authorization code", "endpoint", entry.Endpoint, "client_id", params.ClientID)
	w.Header().Set("Cache-Control", "no-store")
	http.Redirect(w, r, target.String(), http.StatusFound)
}

var authorizePageHTML = htmltemplate.Must(htmltemplate.New("authorize").Parse(`<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta name="robots" content="noindex, nofollow">
<meta name="referrer" content="no-referrer">
<title>Authorize MCP client</title>
<style>
  body { font-family: ui-sans-serif, system-ui, -apple-system, "Segoe UI", Roboto, sans-serif;
         margin: 0; padding: 2rem 1rem; line-height: 1.5; color-scheme: light dark; }
  main { max-width: 32rem; margin: 0 auto; }
  h1 { font-size: 1.25rem; }
  label { display: block; font-size: .9rem; margin-bottom: .35rem; opacity: .85; }
  input { font: inherit; padding: .5rem .75rem; border-radius: .5rem; border: 1px solid #888;
          background: transparent; color: inherit; width: 100%; box-sizing: border-box; }
  button { font: inherit; margin-top: 1rem; padding: .55rem 1.1rem; border-radius: .5rem;
           border: 1px solid #888; background: #2563eb; color: #fff; cursor: pointer; }
  .error { color: #dc2626; font-size: .9rem; min-height: 1.2em; }
  .note { font-size: .85rem; opacity: .75; }
</style>
</head>
<body>
<main>
  <h1>Authorize {{if .ClientName}}{{.ClientName}}{{else}}an MCP client{{end}}</h1>
  <p class="note">This client is asking to act on the message bus with your endpoint. Enter your
  requester token to approve. The token is used once to issue the access token and is not stored.</p>
  <form method="post" autocomplete="off">
    {{range .Hidden}}<input type="hidden" name="{{.Name}}" value="{{.Value}}">{{end}}
    <label for="requester_token">Requester token</label>
    <input id="requester_token" name="requester_token" type="password" spellcheck="false"
           autocomplete="off" required>
    <button type="submit">Approve</button>
  </form>
  <p class="error" role="alert">{{.Error}}</p>
</main>
</body>
</html>
`))

func (s *Server) writeAuthorizePage(w http.ResponseWriter, status int, data authorizePageData) {
	h := w.Header()
	h.Set("Content-Type", "text/html; charset=utf-8")
	h.Set("Cache-Control", "no-store")
	h.Set("X-Content-Type-Options", "nosniff")
	h.Set("Referrer-Policy", "no-referrer")
	h.Set("Content-Security-Policy",
		"default-src 'none'; style-src 'unsafe-inline'; form-action 'self'; base-uri 'none'")
	w.WriteHeader(status)
	_ = authorizePageHTML.Execute(w, data)
}

// handleOAuthToken serves the token endpoint (POST /<hash>/oauth/token).
func (s *Server) handleOAuthToken(w http.ResponseWriter, r *http.Request, info proxy.Info) {
	if !s.cfg.MCPEnabled {
		s.notFound(w, r, info, s.now())
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, s.cfg.MaxBodyBytes)
	if err := r.ParseForm(); err != nil {
		writeOAuthError(w, http.StatusBadRequest, "invalid_request", "cannot read the token request")
		return
	}
	grantType := strings.TrimSpace(r.PostFormValue("grant_type"))
	clientID := strings.TrimSpace(r.PostFormValue("client_id"))
	switch grantType {
	case "authorization_code":
		code := strings.TrimSpace(r.PostFormValue("code"))
		redirectURI := strings.TrimSpace(r.PostFormValue("redirect_uri"))
		verifier := strings.TrimSpace(r.PostFormValue("code_verifier"))
		if code == "" || verifier == "" {
			writeOAuthError(w, http.StatusBadRequest, "invalid_request", "code and code_verifier are required")
			return
		}
		resp, err := s.oauth.ExchangeCode(code, clientID, redirectURI, verifier)
		if err != nil {
			writeOAuthExchangeError(w, err)
			return
		}
		s.log.Info("issued OAuth access token", "client_id", clientID)
		writeJSON(w, http.StatusOK, resp)
	case "refresh_token":
		refresh := strings.TrimSpace(r.PostFormValue("refresh_token"))
		if refresh == "" {
			writeOAuthError(w, http.StatusBadRequest, "invalid_request", "refresh_token is required")
			return
		}
		resp, err := s.oauth.Refresh(refresh, clientID)
		if err != nil {
			writeOAuthExchangeError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, resp)
	default:
		writeOAuthError(w, http.StatusBadRequest, "unsupported_grant_type",
			"only authorization_code and refresh_token are supported")
	}
}

func writeOAuthExchangeError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, auth.ErrPKCEFailed):
		writeOAuthError(w, http.StatusBadRequest, "invalid_grant", "code_verifier does not match code_challenge")
	case errors.Is(err, auth.ErrInvalidGrant):
		writeOAuthError(w, http.StatusBadRequest, "invalid_grant", "the grant is invalid or expired")
	case errors.Is(err, auth.ErrInvalidRedirectURI):
		writeOAuthError(w, http.StatusBadRequest, "invalid_grant", "redirect_uri does not match")
	case errors.Is(err, auth.ErrUnknownClient):
		writeOAuthError(w, http.StatusBadRequest, "invalid_client", "unknown client")
	default:
		writeOAuthError(w, http.StatusBadRequest, "invalid_request", err.Error())
	}
}

func writeOAuthError(w http.ResponseWriter, status int, code, description string) {
	writeJSON(w, status, map[string]string{
		"error":             code,
		"error_description": description,
	})
}

// handleAuthorizationServerMetadata serves
// GET /<hash>/.well-known/oauth-authorization-server.
func (s *Server) handleAuthorizationServerMetadata(w http.ResponseWriter, r *http.Request, info proxy.Info) {
	if !s.cfg.MCPEnabled {
		s.notFound(w, r, info, s.now())
		return
	}
	if r.Method != http.MethodGet {
		methodNotAllowed(w, "GET")
		return
	}
	issuer := s.hashURL(r, info)
	writeJSON(w, http.StatusOK, map[string]any{
		"issuer":                                issuer,
		"authorization_endpoint":                issuer + "/oauth/authorize",
		"token_endpoint":                        issuer + "/oauth/token",
		"registration_endpoint":                 issuer + "/oauth/register",
		"response_types_supported":              []string{"code"},
		"grant_types_supported":                 []string{"authorization_code", "refresh_token"},
		"code_challenge_methods_supported":      []string{"S256"},
		"token_endpoint_auth_methods_supported": []string{"none"},
		"scopes_supported":                      []string{"bus.read", "bus.write"},
	})
}

// handleProtectedResourceMetadata serves
// GET /<hash>/.well-known/oauth-protected-resource.
func (s *Server) handleProtectedResourceMetadata(w http.ResponseWriter, r *http.Request, info proxy.Info) {
	if !s.cfg.MCPEnabled {
		s.notFound(w, r, info, s.now())
		return
	}
	if r.Method != http.MethodGet {
		methodNotAllowed(w, "GET")
		return
	}
	issuer := s.hashURL(r, info)
	writeJSON(w, http.StatusOK, map[string]any{
		"resource":                 issuer + "/mcp",
		"authorization_servers":    []string{issuer},
		"bearer_methods_supported": []string{"header"},
		"scopes_supported":         []string{"bus.read", "bus.write"},
	})
}

// ensure json is used (writeJSON lives in errors.go).
var _ = json.Marshal
