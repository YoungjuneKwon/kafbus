// Package cli implements the kafbus one-shot command line client.
package cli

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/YoungjuneKwon/kafbus/internal/buildinfo"
)

// apiClient calls the gateway REST API.
type apiClient struct {
	base      string
	hashKey   string
	token     string
	http      *http.Client
	userAgent string
	debugf    func(format string, args ...any)
}

// newAPIClient builds a client for the gateway.
func newAPIClient(base, hashKey, token string, timeout time.Duration, debugf func(string, ...any)) (*apiClient, error) {
	base = strings.TrimRight(strings.TrimSpace(base), "/")
	if base == "" {
		return nil, errors.New("--gateway-url (KAFBUS_GATEWAY_URL) is required")
	}
	parsed, err := url.Parse(base)
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		return nil, errors.New("--gateway-url must be an absolute URL such as https://bus.example.com")
	}
	if parsed.Scheme != "https" && parsed.Scheme != "http" {
		return nil, errors.New("--gateway-url must use http or https")
	}
	if strings.TrimSpace(hashKey) == "" {
		return nil, errors.New("--url-hash-key (KAFBUS_URL_HASH_KEY) is required")
	}
	if strings.TrimSpace(token) == "" {
		return nil, errors.New("--token (KAFBUS_TOKEN) is required")
	}
	return &apiClient{
		base:      base,
		hashKey:   hashKey,
		token:     token,
		userAgent: buildinfo.UserAgent("kafbus"),
		debugf:    debugf,
		http: &http.Client{
			Timeout: timeout,
			Transport: &http.Transport{
				Proxy:                 http.ProxyFromEnvironment,
				MaxIdleConns:          4,
				IdleConnTimeout:       30 * time.Second,
				TLSHandshakeTimeout:   10 * time.Second,
				ExpectContinueTimeout: 1 * time.Second,
			},
		},
	}, nil
}

// endpointURL builds the external URL of an API path.
func (c *apiClient) endpointURL(path string) string {
	return c.base + "/" + c.hashKey + path
}

// apiResponse is the raw answer of the gateway.
type apiResponse struct {
	Status int
	Body   []byte
}

// errorMessage extracts the human readable error from an error response.
func (r apiResponse) errorMessage() string {
	var body struct {
		Error struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(r.Body, &body); err == nil && body.Error.Message != "" {
		return body.Error.Message
	}
	text := strings.TrimSpace(string(r.Body))
	if len(text) > 200 {
		text = text[:200]
	}
	return text
}

// call performs one request against the gateway.
func (c *apiClient) call(method, path string, query url.Values, payload any) (apiResponse, error) {
	target := c.endpointURL(path)
	if len(query) > 0 {
		target += "?" + query.Encode()
	}
	var body io.Reader
	if payload != nil {
		encoded, err := json.Marshal(payload)
		if err != nil {
			return apiResponse{}, fmt.Errorf("cannot encode request: %w", err)
		}
		body = bytes.NewReader(encoded)
	}
	req, err := http.NewRequest(method, target, body)
	if err != nil {
		return apiResponse{}, fmt.Errorf("cannot build request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", c.userAgent)
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if c.debugf != nil {
		c.debugf("%s %s", method, path)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return apiResponse{}, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 32<<20))
	if err != nil {
		return apiResponse{}, err
	}
	return apiResponse{Status: resp.StatusCode, Body: data}, nil
}
