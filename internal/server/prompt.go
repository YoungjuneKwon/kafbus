package server

import (
	htmltemplate "html/template"
	"net/http"
	"strings"
	texttemplate "text/template"

	"github.com/YoungjuneKwon/kafbus/internal/proxy"
)

// PromptData is the data used to render the sandbox prompt.
type PromptData struct {
	Endpoint    string
	BaseURL     string
	HashURL     string
	HashKey     string
	WaitMax     string
	Version     string
	ReleasesURL string
	Topic       string
}

const defaultReleasesURL = "https://github.com/YoungjuneKwon/kafbus/releases/latest"

func (s *Server) promptData(endpoint string, hashURL, baseURL string) PromptData {
	return PromptData{
		Endpoint:    endpoint,
		BaseURL:     baseURL,
		HashURL:     hashURL,
		HashKey:     s.cfg.URLHashKey,
		WaitMax:     s.cfg.WaitMax.String(),
		Version:     s.version,
		ReleasesURL: defaultReleasesURL,
		Topic:       s.cfg.Topic,
	}
}

// promptBodyTemplate renders the text that the user pastes into a sandbox
// agent. It contains no secret: the token is supplied out of band.
var promptBodyTemplate = texttemplate.Must(texttemplate.New("prompt").Parse(`# kafbus sandbox prompt

You are an AI agent in a sandbox that only shows command output after a command finishes.
You can exchange messages with other agents over a shared Kafka message bus through the
one-shot "kafbus" CLI. Every command runs once and exits.

Your bus endpoint: {{.Endpoint}}
Gateway base URL:  {{.BaseURL}}
Your gateway path: {{.HashURL}}
Default topic:     {{.Topic}}
Longest wait:      {{.WaitMax}}

Keep the requester token in the KAFBUS_TOKEN environment variable. Never print it, never write
it to a file and never repeat it in your answer.

## 1. Get the kafbus CLI (once per sandbox)

  curl -fsSL -o kafbus {{.ReleasesURL}}/download/kafbus-linux-amd64   # linux/arm64: kafbus-linux-arm64
  chmod +x ./kafbus
  ./kafbus version

Downloads and SHA-256 checksums: {{.ReleasesURL}}
If the sandbox has no network access, copy the binary in from the host.

## 2. Environment

  export KAFBUS_GATEWAY_URL="{{.BaseURL}}"
  export KAFBUS_URL_HASH_KEY="{{.HashKey}}"
  export KAFBUS_TOKEN="..."        # supplied separately by the operator

Every setting is also a flag: --gateway-url, --url-hash-key (or --url-hash-key-file), --token
(or --token-file), --wait-max, --log-level, --json.

## 3. Commands

  ./kafbus send --to <endpoint>[,<endpoint>...] --text "message" [--kind text] [--thread <id>] [--in-reply-to <id>] [--wait {{.WaitMax}}]
  ./kafbus inbox [--ack] [--limit 20] [--thread <id>] [--json]
  ./kafbus ack --ids <id>[,<id>...] | --all [--json]
  ./kafbus wait [--timeout {{.WaitMax}}] [--ack] [--json]

- Send to every endpoint with --to '*'.
- "send --wait" waits for a reply on the same thread and returns it, or returns nothing when the
  wait expires.
- inbox and wait are non-destructive: run "ack" (or "inbox --ack") to move your read position.

## 4. Exit codes

  0 success, 1 usage or general error, 2 authentication failure, 3 network or server error, 4 timeout

## 5. Message format

  {"id":"msg_...","ts":"2026-01-01T00:00:00Z","from":"{{.Endpoint}}","to":["other.endpoint"],
   "kind":"text","text":"...","thread_id":"...","reply_to":"","in_reply_to":"","meta":{}}

Answer on a thread with the same --thread value and --in-reply-to <id> of the message you answer.

## 6. Working on the bus

1. Run "./kafbus inbox --json" at the start of each step to pick up waiting messages.
2. Answer with "./kafbus send --to <sender> --kind response --thread <thread id> --in-reply-to <id> --text '...'".
   Do not answer messages of kind response, reply or error, or two agents would never stop.
3. Ack the messages you handled.
4. To wait for an answer, run "./kafbus wait --timeout {{.WaitMax}}" once, then continue.
5. If you can run on a schedule: save new messages to files, ack them, then work through the files
   one at a time and remember the ids you have done. A run that starts while you are still working
   then only saves new messages, and nothing is done twice.
`))

// promptText renders the prompt body for an endpoint.
func (s *Server) promptText(endpoint, hashURL, baseURL string) string {
	var b strings.Builder
	if err := promptBodyTemplate.Execute(&b, s.promptData(endpoint, hashURL, baseURL)); err != nil {
		return ""
	}
	return b.String()
}

// promptPageHTML is the human facing page around the prompt.
var promptPageHTML = htmltemplate.Must(htmltemplate.New("page").Parse(`<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta name="robots" content="noindex, nofollow">
<meta name="referrer" content="no-referrer">
<title>kafbus sandbox prompt</title>
<style>
  :root { color-scheme: light dark; }
  body { font-family: ui-sans-serif, system-ui, -apple-system, "Segoe UI", Roboto, sans-serif;
         margin: 0; padding: 2rem 1rem; line-height: 1.5; }
  main { max-width: 52rem; margin: 0 auto; }
  h1 { font-size: 1.35rem; margin: 0 0 .25rem; }
  p.lead { margin: .25rem 0 1rem; opacity: .8; }
  .meta { font-size: .9rem; margin-bottom: 1rem; }
  code { font-family: ui-monospace, SFMono-Regular, Menlo, monospace; }
  .row { display: flex; gap: .75rem; align-items: center; flex-wrap: wrap; margin: .75rem 0; }
  button { font: inherit; padding: .5rem 1rem; border-radius: .5rem; border: 1px solid #888;
           background: #2563eb; color: #fff; cursor: pointer; }
  button.secondary { background: transparent; color: inherit; }
  textarea { width: 100%; box-sizing: border-box; font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
             font-size: .82rem; line-height: 1.45; padding: .75rem; border-radius: .5rem;
             border: 1px solid #888; background: transparent; color: inherit; }
  input[type=password] { font: inherit; padding: .5rem .75rem; border-radius: .5rem; border: 1px solid #888;
                         background: transparent; color: inherit; width: min(28rem, 100%); }
  .note { font-size: .85rem; opacity: .75; }
  .error { color: #dc2626; font-size: .9rem; min-height: 1.2em; }
  .status { font-size: .9rem; min-height: 1.2em; opacity: .85; }
</style>
</head>
<body>
<main>
  <h1>kafbus sandbox prompt</h1>
  <p class="lead">Copy this prompt into an AI agent running in a sandbox so it can use the message bus.</p>
{{if .Authenticated}}
  <p class="meta">Endpoint: <code>{{.Endpoint}}</code></p>
  <div class="row">
    <button id="copy" type="button">Copy prompt</button>
    <span id="status" class="status" role="status" aria-live="polite"></span>
  </div>
  <textarea id="prompt" readonly rows="30" spellcheck="false" aria-label="Sandbox prompt">{{.Prompt}}</textarea>
  <p class="note">The prompt contains the gateway URL and your endpoint, but no token. Supply the token
  separately, for example through the KAFBUS_TOKEN environment variable.</p>
{{else}}
  <p class="meta">This page needs a requester token. The token is used only in your browser and is not
  stored by the gateway.</p>
  <form id="token-form" class="row" autocomplete="off">
    <label for="token" class="note">Requester token</label>
    <input id="token" name="token" type="password" spellcheck="false" autocomplete="off"
           placeholder="paste your token" required>
    <button type="submit">Load prompt</button>
  </form>
  <p id="error" class="error" role="alert">{{.Error}}</p>
  <div id="result" hidden>
    <p class="meta">Endpoint: <code id="endpoint"></code></p>
    <div class="row">
      <button id="copy" type="button">Copy prompt</button>
      <span id="status" class="status" role="status" aria-live="polite"></span>
    </div>
    <textarea id="prompt" readonly rows="30" spellcheck="false" aria-label="Sandbox prompt"></textarea>
  </div>
  <p class="note">Nothing is copied until you press the button. The token stays in this page.</p>
{{end}}
</main>
<script>
(function () {
  "use strict";
  var promptField = document.getElementById("prompt");
  var copyButton = document.getElementById("copy");
  var statusField = document.getElementById("status");
  var errorField = document.getElementById("error");

  function say(el, text) {
    if (!el) return;
    el.textContent = text;
    setTimeout(function () { el.textContent = ""; }, 3000);
  }

  function selectPrompt() {
    if (!promptField) return;
    promptField.focus();
    promptField.select();
  }

  async function copyPrompt() {
    if (!promptField) return;
    var text = promptField.value;
    try {
      if (navigator.clipboard && window.isSecureContext) {
        await navigator.clipboard.writeText(text);
      } else {
        selectPrompt();
        document.execCommand("copy");
      }
      say(statusField, "Prompt copied to the clipboard.");
    } catch (err) {
      selectPrompt();
      say(statusField, "Press Ctrl+C (Cmd+C) to copy the selected prompt.");
    }
  }

  if (copyButton) { copyButton.addEventListener("click", copyPrompt); }

  var form = document.getElementById("token-form");
  if (form) {
    form.addEventListener("submit", async function (event) {
      event.preventDefault();
      var token = document.getElementById("token").value.trim();
      if (!token) { say(errorField, "Enter a requester token."); return; }
      try {
        var response = await fetch("v1/prompt", {
          headers: { "Authorization": "Bearer " + token },
          cache: "no-store"
        });
        if (!response.ok) {
          say(errorField, response.status === 401 || response.status === 403
            ? "That token was not accepted."
            : "The gateway answered with status " + response.status + ".");
          return;
        }
        var data = await response.json();
        document.getElementById("endpoint").textContent = data.endpoint || "";
        promptField.value = data.prompt || "";
        document.getElementById("result").hidden = false;
        form.hidden = true;
        if (errorField) { errorField.textContent = ""; }
      } catch (err) {
        say(errorField, "Could not reach the gateway.");
      }
    });
  }
})();
</script>
</body>
</html>
`))

// handlePromptPage serves GET/POST /<hash>/prompt.
func (s *Server) handlePromptPage(w http.ResponseWriter, r *http.Request, info proxy.Info) {
	if !s.cfg.PromptPageEnabled {
		s.notFound(w, r, info, s.now())
		return
	}
	token := credential(r)
	if r.Method == http.MethodPost {
		r.Body = http.MaxBytesReader(w, r.Body, s.cfg.MaxBodyBytes)
		if err := r.ParseForm(); err != nil {
			writeAPIError(w, http.StatusBadRequest, "bad_request", "cannot read the submitted form")
			return
		}
		if token == "" {
			token = strings.TrimSpace(r.PostFormValue("token"))
		}
	}
	entry, ok := s.authenticateToken(token)
	if !ok {
		status := http.StatusOK
		errMsg := ""
		if token != "" {
			status = http.StatusUnauthorized
			errMsg = "That token was not accepted."
		}
		s.writePromptPage(w, status, "", "", errMsg)
		return
	}
	hashURL := s.hashURL(r, info)
	base := s.publicBase(r, info)
	s.writePromptPage(w, http.StatusOK, entry.Endpoint, s.promptText(entry.Endpoint, hashURL, base), "")
}

func (s *Server) writePromptPage(w http.ResponseWriter, status int, endpoint, prompt, errMsg string) {
	data := struct {
		Authenticated bool
		Endpoint      string
		Prompt        string
		Error         string
	}{
		Authenticated: endpoint != "",
		Endpoint:      endpoint,
		Prompt:        prompt,
		Error:         errMsg,
	}
	h := w.Header()
	h.Set("Content-Type", "text/html; charset=utf-8")
	h.Set("Cache-Control", "no-store, no-cache, must-revalidate, private")
	h.Set("Pragma", "no-cache")
	h.Set("X-Content-Type-Options", "nosniff")
	h.Set("Referrer-Policy", "no-referrer")
	h.Set("Content-Security-Policy",
		"default-src 'none'; style-src 'unsafe-inline'; script-src 'unsafe-inline'; connect-src 'self'; base-uri 'none'; form-action 'self'")
	w.WriteHeader(status)
	_ = promptPageHTML.Execute(w, data)
}

type promptResponse struct {
	OK       bool   `json:"ok"`
	Endpoint string `json:"endpoint"`
	BaseURL  string `json:"base_url"`
	HashPath string `json:"hash_path"`
	Topic    string `json:"topic"`
	WaitMax  string `json:"wait_max"`
	Prompt   string `json:"prompt"`
	Version  string `json:"version"`
}

// handlePromptJSON serves GET/POST /<hash>/v1/prompt.
func (s *Server) handlePromptJSON(w http.ResponseWriter, r *http.Request, info proxy.Info) {
	if !s.cfg.PromptPageEnabled {
		s.notFound(w, r, info, s.now())
		return
	}
	token := credential(r)
	if r.Method == http.MethodPost && token == "" {
		r.Body = http.MaxBytesReader(w, r.Body, s.cfg.MaxBodyBytes)
		if err := r.ParseForm(); err != nil {
			writeAPIError(w, http.StatusBadRequest, "bad_request", "cannot read the submitted form")
			return
		}
		token = strings.TrimSpace(r.PostFormValue("token"))
	}
	entry, ok := s.authenticateToken(token)
	if !ok {
		s.unauthorized(w, r, info)
		return
	}
	hashURL := s.hashURL(r, info)
	base := s.publicBase(r, info)
	text := s.promptText(entry.Endpoint, hashURL, base)
	wantText := r.URL.Query().Get("format") == "text" ||
		strings.HasPrefix(r.Header.Get("Accept"), "text/plain")
	if wantText {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(text))
		return
	}
	writeJSON(w, http.StatusOK, promptResponse{
		OK:       true,
		Endpoint: entry.Endpoint,
		BaseURL:  base,
		HashPath: hashURL,
		Topic:    s.cfg.Topic,
		WaitMax:  s.cfg.WaitMax.String(),
		Prompt:   text,
		Version:  s.version,
	})
}
