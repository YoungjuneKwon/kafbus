package auth

import (
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestParseAndLookup(t *testing.T) {
	doc := `{"version":1,"tokens":[
	  {"token":"tok-a","endpoint":"alice.claude","allowed_topics":["kafbus.*"],"allowed_actions":["publish","receive","broadcast"]},
	  {"token":"tok-b","endpoint":"bob.sandbox","allowed_topics":["kafbus.v1"],"allowed_actions":["receive"]},
	  {"token_sha256":"` + hashOf("tok-c") + `","endpoint":"carol.reader"}
	]}`
	tm, err := ParseTokenMap([]byte(doc))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	alice, ok := tm.Lookup("tok-a")
	if !ok || alice.Endpoint != "alice.claude" {
		t.Fatalf("lookup tok-a = %v %v", alice, ok)
	}
	if !alice.AllowsAction(ActionBroadcast) || !alice.AllowsTopic("kafbus.v2", "kafbus.v1") {
		t.Fatalf("alice permissions are wrong")
	}
	bob, ok := tm.Lookup("tok-b")
	if !ok || bob.AllowsAction(ActionBroadcast) {
		t.Fatalf("bob permissions are wrong")
	}
	if bob.AllowsTopic("kafbus.other", "kafbus.v1") {
		t.Fatalf("bob may use a topic he should not")
	}
	carol, ok := tm.Lookup("tok-c")
	if !ok || carol.Endpoint != "carol.reader" {
		t.Fatalf("hashed token lookup failed")
	}
	if _, ok := tm.Lookup("wrong"); ok {
		t.Fatalf("unknown token accepted")
	}
	if _, ok := tm.Lookup(""); ok {
		t.Fatalf("empty token accepted")
	}
	if len(tm.Secrets()) != 2 {
		t.Fatalf("secrets = %v", tm.Secrets())
	}
	if len(tm.Endpoints()) != 3 {
		t.Fatalf("endpoints = %v", tm.Endpoints())
	}
}

func hashOf(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

func TestParseErrors(t *testing.T) {
	cases := map[string]string{
		"empty":            ``,
		"not json":         `nope`,
		"no tokens":        `{"tokens":[]}`,
		"no endpoint":      `{"tokens":[{"token":"t"}]}`,
		"bad endpoint":     `{"tokens":[{"token":"t","endpoint":"a b"}]}`,
		"both token forms": `{"tokens":[{"token":"t","token_sha256":"aa","endpoint":"e"}]}`,
		"bad hash":         `{"tokens":[{"token_sha256":"zz","endpoint":"e"}]}`,
		"short hash":       `{"tokens":[{"token_sha256":"abcd","endpoint":"e"}]}`,
		"no secret":        `{"tokens":[{"endpoint":"e"}]}`,
		"duplicate token":  `{"tokens":[{"token":"t","endpoint":"a"},{"token":"t","endpoint":"b"}]}`,
		"bad action":       `{"tokens":[{"token":"t","endpoint":"e","allowed_actions":["delete"]}]}`,
	}
	for name, doc := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := ParseTokenMap([]byte(doc)); err == nil {
				t.Fatalf("accepted %s", name)
			}
		})
	}
}

func TestDefaultActionsAndTopics(t *testing.T) {
	tm, err := ParseTokenMap([]byte(`{"tokens":[{"token":"t","endpoint":"e"}]}`))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	e, _ := tm.Lookup("t")
	if !e.AllowsAction(ActionPublish) || !e.AllowsAction(ActionReceive) || e.AllowsAction(ActionBroadcast) {
		t.Fatalf("default actions are wrong")
	}
	if !e.AllowsTopic("kafbus.v1", "kafbus.v1") || e.AllowsTopic("other", "kafbus.v1") {
		t.Fatalf("default topics are wrong")
	}
}

func TestStoreReload(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "tokens.json")
	if err := os.WriteFile(path, []byte(`{"tokens":[{"token":"one","endpoint":"a"}]}`), 0o600); err != nil {
		t.Fatalf("write: %v", err)
	}
	store, err := LoadStore(path, "")
	if err != nil {
		t.Fatalf("load store: %v", err)
	}
	if _, ok := store.Get().Lookup("one"); !ok {
		t.Fatalf("first token missing")
	}
	if err := os.WriteFile(path, []byte(`{"tokens":[{"token":"two","endpoint":"b"}]}`), 0o600); err != nil {
		t.Fatalf("rewrite: %v", err)
	}
	if _, ok := store.Get().Lookup("one"); !ok {
		t.Fatalf("store changed before reload")
	}
	if err := store.Reload(); err != nil {
		t.Fatalf("reload: %v", err)
	}
	if _, ok := store.Get().Lookup("two"); !ok {
		t.Fatalf("reloaded token missing")
	}
	if _, ok := store.Get().Lookup("one"); ok {
		t.Fatalf("old token still valid after reload")
	}

	if err := os.WriteFile(path, []byte(`broken`), 0o600); err != nil {
		t.Fatalf("break file: %v", err)
	}
	if err := store.Reload(); err == nil {
		t.Fatalf("broken token map accepted")
	}
	if _, ok := store.Get().Lookup("two"); !ok {
		t.Fatalf("failed reload discarded the previous map")
	}
}

func TestOAuthPKCEAndCodeFlow(t *testing.T) {
	s := NewOAuth(time.Hour, 24*time.Hour, 5*time.Minute)
	client, err := s.RegisterClient(ClientRegistration{
		RedirectURIs: []string{"https://client.example.com/cb"},
		ClientName:   "test",
	})
	if err != nil {
		t.Fatalf("register: %v", err)
	}
	verifier := "verifier-0123456789-0123456789-0123456789"
	challenge := S256Challenge(verifier)
	if !VerifyPKCE(verifier, challenge) {
		t.Fatalf("pkce did not verify")
	}
	if VerifyPKCE("wrong", challenge) {
		t.Fatalf("pkce verified a wrong verifier")
	}

	code, err := s.IssueCode(AuthorizationRequest{
		ClientID:      client.ID,
		RedirectURI:   "https://client.example.com/cb",
		CodeChallenge: challenge,
		Endpoint:      "alice.claude",
	})
	if err != nil {
		t.Fatalf("issue code: %v", err)
	}
	if _, err := s.ExchangeCode(code, client.ID, "https://client.example.com/cb", "wrong-verifier"); err == nil {
		t.Fatalf("wrong verifier accepted")
	}
	// the code is single use
	if _, err := s.ExchangeCode(code, client.ID, "https://client.example.com/cb", verifier); err == nil {
		t.Fatalf("a consumed code was accepted again")
	}

	code, err = s.IssueCode(AuthorizationRequest{
		ClientID:      client.ID,
		RedirectURI:   "https://client.example.com/cb",
		CodeChallenge: challenge,
		Endpoint:      "alice.claude",
	})
	if err != nil {
		t.Fatalf("issue code: %v", err)
	}
	tokens, err := s.ExchangeCode(code, client.ID, "https://client.example.com/cb", verifier)
	if err != nil {
		t.Fatalf("exchange: %v", err)
	}
	if tokens.AccessToken == "" || tokens.RefreshToken == "" || tokens.TokenType != "Bearer" {
		t.Fatalf("tokens = %+v", tokens)
	}
	endpoint, ok := s.Resolve(tokens.AccessToken)
	if !ok || endpoint != "alice.claude" {
		t.Fatalf("resolve = %q %v", endpoint, ok)
	}
	if _, ok := s.Resolve("kaf_at_unknown"); ok {
		t.Fatalf("unknown access token resolved")
	}

	refreshed, err := s.Refresh(tokens.RefreshToken, client.ID)
	if err != nil {
		t.Fatalf("refresh: %v", err)
	}
	if refreshed.AccessToken == tokens.AccessToken {
		t.Fatalf("refresh returned the same access token")
	}
	if _, ok := s.Resolve(refreshed.AccessToken); !ok {
		t.Fatalf("refreshed token does not resolve")
	}
	// the old refresh token is single use
	if _, err := s.Refresh(tokens.RefreshToken, client.ID); err == nil {
		t.Fatalf("old refresh token accepted")
	}
}

func TestOAuthClientValidation(t *testing.T) {
	s := NewOAuth(time.Hour, time.Hour, time.Minute)
	for _, reg := range []ClientRegistration{
		{},
		{RedirectURIs: []string{"not-a-url"}},
		{RedirectURIs: []string{"ftp://x/y"}},
		{RedirectURIs: []string{"https://x/y"}, TokenEndpointAuthMethod: "client_secret_basic"},
		{RedirectURIs: []string{"https://x/y"}, GrantTypes: []string{"password"}},
	} {
		if _, err := s.RegisterClient(reg); err == nil {
			t.Fatalf("accepted invalid registration %+v", reg)
		}
	}
	client, err := s.RegisterClient(ClientRegistration{RedirectURIs: []string{"https://x/y"}})
	if err != nil {
		t.Fatalf("register: %v", err)
	}
	if !client.AllowsRedirect("https://x/y") || client.AllowsRedirect("https://x/z") {
		t.Fatalf("redirect validation is wrong")
	}
	if _, err := s.IssueCode(AuthorizationRequest{ClientID: "unknown", RedirectURI: "https://x/y"}); err == nil {
		t.Fatalf("unknown client accepted")
	}
	if _, err := s.IssueCode(AuthorizationRequest{ClientID: client.ID, RedirectURI: "https://x/z"}); err == nil {
		t.Fatalf("unregistered redirect accepted")
	}
}

func TestOAuthExpiry(t *testing.T) {
	s := NewOAuth(20*time.Millisecond, 20*time.Millisecond, 10*time.Millisecond)
	client, _ := s.RegisterClient(ClientRegistration{RedirectURIs: []string{"https://x/y"}})
	code, err := s.IssueCode(AuthorizationRequest{ClientID: client.ID, RedirectURI: "https://x/y", Endpoint: "e"})
	if err != nil {
		t.Fatalf("issue: %v", err)
	}
	time.Sleep(20 * time.Millisecond)
	if _, err := s.ExchangeCode(code, client.ID, "https://x/y", ""); err == nil {
		t.Fatalf("expired code accepted")
	}
	code, _ = s.IssueCode(AuthorizationRequest{ClientID: client.ID, RedirectURI: "https://x/y", Endpoint: "e"})
	tokens, err := s.ExchangeCode(code, client.ID, "https://x/y", "")
	if err != nil {
		t.Fatalf("exchange: %v", err)
	}
	time.Sleep(30 * time.Millisecond)
	if _, ok := s.Resolve(tokens.AccessToken); ok {
		t.Fatalf("expired access token resolved")
	}
}

func TestTokenMapEntryForEndpoint(t *testing.T) {
	tm, err := ParseTokenMap([]byte(`{"tokens":[{"token":"t","endpoint":"e","allowed_actions":["receive"]}]}`))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	e, ok := tm.EntryForEndpoint("e")
	if !ok || !e.AllowsAction(ActionReceive) {
		t.Fatalf("entry for endpoint = %v %v", e, ok)
	}
	if _, ok := tm.EntryForEndpoint("missing"); ok {
		t.Fatalf("unknown endpoint resolved")
	}
	if strings.TrimSpace(tm.Endpoints()[0]) != "e" {
		t.Fatalf("endpoints = %v", tm.Endpoints())
	}
}

func TestOAuthStateSurvivesRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "oauth.json")
	open := func() *OAuth {
		t.Helper()
		o := NewOAuth(time.Hour, 24*time.Hour, time.Minute)
		if err := o.Persist(path, func(err error) { t.Error(err) }); err != nil {
			t.Fatal(err)
		}
		return o
	}
	o := open()
	c, err := o.RegisterClient(ClientRegistration{RedirectURIs: []string{"https://client.example.com/cb"}})
	if err != nil {
		t.Fatal(err)
	}
	code, err := o.IssueCode(AuthorizationRequest{ClientID: c.ID, RedirectURI: c.RedirectURIs[0], CodeChallenge: S256Challenge("v"), Endpoint: "alice.web"})
	if err != nil {
		t.Fatal(err)
	}
	first, err := o.ExchangeCode(code, c.ID, c.RedirectURIs[0], "v")
	if err != nil {
		t.Fatal(err)
	}

	o = open()
	if e, ok := o.Resolve(first.AccessToken); !ok || e != "alice.web" {
		t.Fatalf("access token after a restart: %q %t", e, ok)
	}
	second, err := o.Refresh(first.RefreshToken, c.ID)
	if err != nil {
		t.Fatal(err)
	}
	o = open()
	if _, err := o.Refresh(first.RefreshToken, c.ID); err == nil {
		t.Error("a used refresh token came back with the restart")
	}
	if _, ok := o.ClientByID(c.ID); !ok {
		t.Error("the client is gone")
	}
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, secret := range []string{first.AccessToken, first.RefreshToken, second.AccessToken, second.RefreshToken} {
		if strings.Contains(string(b), secret) {
			t.Error("the file contains a usable token")
		}
	}
	if info, _ := os.Stat(path); info.Mode().Perm() != 0o600 {
		t.Errorf("mode %v", info.Mode())
	}
	if err := os.WriteFile(path, []byte("{broken"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := NewOAuth(time.Hour, time.Hour, time.Minute).Persist(path, nil); err == nil {
		t.Error("a damaged file was accepted")
	}
	if b, _ := os.ReadFile(path); string(b) != "{broken" {
		t.Error("a damaged file was overwritten")
	}
}
