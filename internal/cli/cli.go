package cli

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/YoungjuneKwon/kafbus/internal/buildinfo"
	"github.com/YoungjuneKwon/kafbus/internal/config"
	"github.com/YoungjuneKwon/kafbus/internal/gateway"
)

// Exit codes (KAFBUS-9).
const (
	ExitOK      = 0
	ExitUsage   = 1
	ExitAuth    = 2
	ExitNetwork = 3
	ExitTimeout = 4
)

// cliSettings are the settings every command understands (KAFBUS-7).
var cliSettings = []config.Setting{
	{Name: "gateway-url", Help: "gateway base URL, for example https://bus.example.com"},
	{Name: "url-hash-key", Secret: true, File: true, Help: "hash key of the gateway path"},
	{Name: "token", Secret: true, File: true, Help: "requester token"},
	{Name: "wait-max", Default: "60s", Help: "upper bound accepted for any wait"},
	{Name: "log-level", Default: "info", Help: "log level: debug, info, warn, error"},
	{Name: "json", Default: "false", Kind: config.KindBool, Help: "print machine readable JSON instead of a summary"},
	{Name: "http-timeout", Default: "90s", Help: "overall HTTP timeout (not the bus wait)"},
}

// exitError carries an exit code and a message.
type exitError struct {
	Code int
	Msg  string
}

func (e *exitError) Error() string { return e.Msg }

func usageError(format string, args ...any) *exitError {
	return &exitError{Code: ExitUsage, Msg: fmt.Sprintf(format, args...)}
}

// Run executes the CLI and returns the process exit code.
func Run(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		printUsage(stderr)
		return ExitUsage
	}
	command := args[0]
	rest := args[1:]
	switch command {
	case "help", "-h", "--help":
		printUsage(stdout)
		return ExitOK
	case "version", "--version", "-V", "-version":
		fmt.Fprintf(stdout, "kafbus %s\n", buildinfo.String())
		return ExitOK
	case "gateway":
		if err := gateway.Run("kafbus gateway", rest, stdout, stderr); err != nil {
			fmt.Fprintln(stderr, "kafbus gateway:", err)
			return ExitUsage
		}
		return ExitOK
	case "send", "inbox", "ack", "wait", "route":
	default:
		fmt.Fprintf(stderr, "kafbus: unknown command %q\n\n", command)
		printUsage(stderr)
		return ExitUsage
	}

	var err error
	switch command {
	case "send":
		err = runSend(rest, stdout, stderr)
	case "inbox":
		err = runRead(rest, stdout, stderr, "inbox")
	case "wait":
		err = runRead(rest, stdout, stderr, "wait")
	case "ack":
		err = runAck(rest, stdout, stderr)
	case "route":
		err = runRoute(rest, stdout, stderr)
	}
	if err == nil {
		return ExitOK
	}
	var ee *exitError
	if errors.As(err, &ee) {
		if ee.Msg != "" {
			fmt.Fprintln(stderr, "kafbus:", ee.Msg)
		}
		return ee.Code
	}
	fmt.Fprintln(stderr, "kafbus:", err)
	return ExitNetwork
}

// session holds the resolved settings of one command invocation.
type session struct {
	client  *apiClient
	stdout  io.Writer
	stderr  io.Writer
	json    bool
	waitMax time.Duration
	debug   bool
}

// newFlagSet prepares a flag set with the shared settings.
func newFlagSet(command string, stderr io.Writer) (*flag.FlagSet, *config.Resolver) {
	fs := flag.NewFlagSet("kafbus "+command, flag.ContinueOnError)
	fs.SetOutput(stderr)
	r := config.NewResolver("KAFBUS", fs, cliSettings, nil, stderr)
	return fs, r
}

// newSession builds the client once the flags are parsed.
func newSession(r *config.Resolver, stdout, stderr io.Writer, extraWait time.Duration) (*session, error) {
	gateway, _, err := r.String("gateway-url")
	if err != nil {
		return nil, usageError("%v", err)
	}
	hashKey, _, err := r.Resolve("url-hash-key")
	if err != nil {
		return nil, usageError("%v", err)
	}
	token, _, err := r.Resolve("token")
	if err != nil {
		return nil, usageError("%v", err)
	}
	waitMax, _, err := r.Duration("wait-max")
	if err != nil {
		return nil, usageError("%v", err)
	}
	jsonOut, _, err := r.Bool("json")
	if err != nil {
		return nil, usageError("%v", err)
	}
	timeout, _, err := r.Duration("http-timeout")
	if err != nil {
		return nil, usageError("%v", err)
	}
	level, _, err := r.String("log-level")
	if err != nil {
		return nil, usageError("%v", err)
	}
	debug := strings.EqualFold(strings.TrimSpace(level), "debug")
	// The HTTP timeout must outlast the longest wait the command may perform.
	if timeout < waitMax+15*time.Second {
		timeout = waitMax + 15*time.Second
	}
	if extraWait+15*time.Second > timeout {
		timeout = extraWait + 15*time.Second
	}
	client, err := newAPIClient(gateway, hashKey, token, timeout, func(format string, args ...any) {
		if debug {
			fmt.Fprintf(stderr, "debug: "+format+"\n", args...)
		}
	})
	if err != nil {
		return nil, usageError("%v", err)
	}
	return &session{client: client, stdout: stdout, stderr: stderr, json: jsonOut, waitMax: waitMax, debug: debug}, nil
}

func (s *session) debugf(format string, args ...any) {
	if s.debug {
		fmt.Fprintf(s.stderr, "debug: "+format+"\n", args...)
	}
}

// bounded clamps a requested wait and reports the note to show the user.
func (s *session) bounded(requested time.Duration) (time.Duration, string) {
	if requested <= 0 {
		return 0, ""
	}
	if requested > s.waitMax {
		return s.waitMax, fmt.Sprintf("requested wait %s exceeds --wait-max, using %s", requested, s.waitMax)
	}
	return requested, ""
}

// printJSON writes the raw gateway response.
func (s *session) printJSON(body []byte) {
	var buf bytes.Buffer
	if err := json.Indent(&buf, body, "", "  "); err != nil {
		fmt.Fprintln(s.stdout, string(body))
		return
	}
	fmt.Fprintln(s.stdout, buf.String())
}

// --- send ---------------------------------------------------------------

// multiFlag collects a repeatable string flag, splitting on commas.
type multiFlag []string

func (m *multiFlag) String() string { return strings.Join(*m, ",") }

func (m *multiFlag) Set(v string) error {
	for _, part := range strings.Split(v, ",") {
		if part = strings.TrimSpace(part); part != "" {
			*m = append(*m, part)
		}
	}
	return nil
}

func runSend(args []string, stdout, stderr io.Writer) error {
	fs, r := newFlagSet("send", stderr)
	var to multiFlag
	fs.Var(&to, "to", "recipient endpoint; repeat the flag or separate with commas")
	text := fs.String("text", "", "message text")
	textFile := fs.String("text-file", "", "read the message text from a file")
	kind := fs.String("kind", "text", "message kind")
	thread := fs.String("thread", "", "thread id; defaults to the new message id")
	replyTo := fs.String("reply-to", "", "message id this message replies to")
	inReplyTo := fs.String("in-reply-to", "", "alias of --reply-to")
	topic := fs.String("topic", "", "topic; defaults to the gateway topic")
	wait := fs.String("wait", "", "wait for a reply on the same thread, for example 30s")
	meta := fs.String("meta", "", "message metadata as a JSON object")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return usageError("%v", err)
	}
	if fs.NArg() > 0 {
		return usageError("unexpected argument %q", fs.Arg(0))
	}
	waitDur := time.Duration(0)
	if *wait != "" {
		d, perr := config.ParseDuration(*wait)
		if perr != nil || d < 0 {
			return usageError("--wait must be a duration such as 30s")
		}
		waitDur = d
	}
	sess, err := newSession(r, stdout, stderr, waitDur)
	if err != nil {
		return err
	}
	if len(to) == 0 {
		return usageError("--to is required")
	}
	body := map[string]any{"to": []string(to), "kind": *kind}
	if *textFile != "" {
		data, ferr := os.ReadFile(*textFile)
		if ferr != nil {
			return usageError("cannot read --text-file: %v", ferr)
		}
		body["text"] = string(data)
	} else {
		body["text"] = *text
	}
	if *thread != "" {
		body["thread_id"] = *thread
	}
	if *replyTo != "" {
		body["reply_to"] = *replyTo
	}
	if *inReplyTo != "" {
		body["in_reply_to"] = *inReplyTo
	}
	if *topic != "" {
		body["topic"] = *topic
	}
	if *meta != "" {
		var parsed map[string]any
		if err := json.Unmarshal([]byte(*meta), &parsed); err != nil {
			return usageError("--meta must be a JSON object")
		}
		body["meta"] = parsed
	}
	note := ""
	if waitDur > 0 {
		var clamped time.Duration
		clamped, note = sess.bounded(waitDur)
		body["wait"] = clamped.String()
	}
	if note != "" {
		fmt.Fprintln(sess.stderr, "kafbus:", note)
	}

	resp, err := sess.client.call("POST", "/v1/send", nil, body)
	if err != nil {
		return classifyTransportError(err)
	}
	if code := statusExitCode(resp); code != ExitOK {
		return &exitError{Code: code, Msg: resp.errorMessage()}
	}
	if sess.json {
		sess.printJSON(resp.Body)
		return nil
	}
	var out struct {
		Message struct {
			ID       string   `json:"id"`
			ThreadID string   `json:"thread_id"`
			To       []string `json:"to"`
		} `json:"message"`
		Reply *struct {
			ID       string `json:"id"`
			From     string `json:"from"`
			Text     string `json:"text"`
			ThreadID string `json:"thread_id"`
		} `json:"reply"`
	}
	if err := json.Unmarshal(resp.Body, &out); err != nil {
		return fmt.Errorf("cannot read the gateway answer: %w", err)
	}
	fmt.Fprintf(sess.stdout, "sent %s to %s (thread %s)\n",
		out.Message.ID, strings.Join(out.Message.To, ", "), out.Message.ThreadID)
	if out.Reply != nil {
		fmt.Fprintf(sess.stdout, "reply from %s on thread %s:\n%s\n",
			out.Reply.From, out.Reply.ThreadID, out.Reply.Text)
	}
	return nil
}

// --- inbox and wait -----------------------------------------------------

func runRead(args []string, stdout, stderr io.Writer, command string) error {
	fs, r := newFlagSet(command, stderr)
	limit := fs.Int("limit", 0, "maximum number of messages")
	ack := fs.Bool("ack", false, "advance the read position past returned messages")
	thread := fs.String("thread", "", "only messages on this thread")
	topic := fs.String("topic", "", "topic; defaults to the gateway topic")
	var waitFlag *string
	if command == "wait" {
		waitFlag = fs.String("timeout", "", "how long to wait, for example 50s")
	} else {
		waitFlag = fs.String("wait", "", "poll for at most this long for already delivered messages")
	}
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return usageError("%v", err)
	}
	if fs.NArg() > 0 {
		return usageError("unexpected argument %q", fs.Arg(0))
	}
	requested := time.Duration(0)
	if *waitFlag != "" {
		d, perr := config.ParseDuration(*waitFlag)
		if perr != nil || d < 0 {
			return usageError("--timeout must be a duration such as 50s")
		}
		requested = d
	}
	sess, err := newSession(r, stdout, stderr, requested)
	if err != nil {
		return err
	}
	query := url.Values{}
	if *limit > 0 {
		query.Set("limit", strconv.Itoa(*limit))
	}
	if *ack {
		query.Set("ack", "true")
	}
	if *thread != "" {
		query.Set("thread_id", *thread)
	}
	if *topic != "" {
		query.Set("topic", *topic)
	}
	note := ""
	path := "/v1/inbox"
	if command == "wait" {
		path = "/v1/wait"
		if requested == 0 {
			requested = 30 * time.Second
		}
	}
	if requested > 0 {
		var clamped time.Duration
		clamped, note = sess.bounded(requested)
		if command == "wait" {
			query.Set("timeout", clamped.String())
		} else {
			query.Set("wait", clamped.String())
		}
	}
	if note != "" {
		fmt.Fprintln(sess.stderr, "kafbus:", note)
	}

	resp, err := sess.client.call("GET", path, query, nil)
	if err != nil {
		return classifyTransportError(err)
	}
	if code := statusExitCode(resp); code != ExitOK {
		return &exitError{Code: code, Msg: resp.errorMessage()}
	}
	if sess.json {
		sess.printJSON(resp.Body)
	} else {
		if err := printMessages(sess.stdout, resp.Body); err != nil {
			return err
		}
	}
	var out struct {
		Messages []struct {
			ID string `json:"id"`
		} `json:"messages"`
		Timeout bool `json:"timeout"`
	}
	_ = json.Unmarshal(resp.Body, &out)
	if len(out.Messages) == 0 && command == "wait" {
		sess.debugf("no messages within the wait")
		return &exitError{Code: ExitTimeout, Msg: ""}
	}
	return nil
}

// printMessages renders messages as a short human readable list.
func printMessages(stdout io.Writer, body []byte) error {
	var out struct {
		Endpoint string `json:"endpoint"`
		Count    int    `json:"count"`
		Messages []struct {
			ID       string   `json:"id"`
			TS       string   `json:"ts"`
			From     string   `json:"from"`
			To       []string `json:"to"`
			Kind     string   `json:"kind"`
			Text     string   `json:"text"`
			ThreadID string   `json:"thread_id"`
		} `json:"messages"`
	}
	if err := json.Unmarshal(body, &out); err != nil {
		return fmt.Errorf("cannot read the gateway answer: %w", err)
	}
	if len(out.Messages) == 0 {
		fmt.Fprintln(stdout, "no messages")
		return nil
	}
	fmt.Fprintf(stdout, "%d message(s) for %s\n", len(out.Messages), out.Endpoint)
	for _, m := range out.Messages {
		fmt.Fprintf(stdout, "\n[%s] %s -> %s  kind=%s\n", m.TS, m.From, strings.Join(m.To, ", "), m.Kind)
		fmt.Fprintf(stdout, "  id=%s thread=%s\n", m.ID, m.ThreadID)
		for _, line := range strings.Split(strings.TrimRight(m.Text, "\n"), "\n") {
			fmt.Fprintf(stdout, "  %s\n", line)
		}
	}
	return nil
}

// --- ack ----------------------------------------------------------------

func runAck(args []string, stdout, stderr io.Writer) error {
	fs, r := newFlagSet("ack", stderr)
	var ids multiFlag
	fs.Var(&ids, "ids", "message ids to acknowledge; repeat the flag or separate with commas")
	all := fs.Bool("all", false, "acknowledge every message currently on the topic")
	topic := fs.String("topic", "", "topic; defaults to the gateway topic")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return usageError("%v", err)
	}
	if fs.NArg() > 0 {
		return usageError("unexpected argument %q", fs.Arg(0))
	}
	sess, err := newSession(r, stdout, stderr, 0)
	if err != nil {
		return err
	}
	if !*all && len(ids) == 0 {
		return usageError("give --ids or --all")
	}
	body := map[string]any{"all": *all}
	if len(ids) > 0 {
		body["ids"] = []string(ids)
	}
	if *topic != "" {
		body["topic"] = *topic
	}
	resp, err := sess.client.call("POST", "/v1/ack", nil, body)
	if err != nil {
		return classifyTransportError(err)
	}
	if code := statusExitCode(resp); code != ExitOK {
		return &exitError{Code: code, Msg: resp.errorMessage()}
	}
	if sess.json {
		sess.printJSON(resp.Body)
		return nil
	}
	var out struct {
		Count   int      `json:"count"`
		All     bool     `json:"all"`
		Unknown []string `json:"unknown"`
	}
	if err := json.Unmarshal(resp.Body, &out); err != nil {
		return fmt.Errorf("cannot read the gateway answer: %w", err)
	}
	if out.All {
		fmt.Fprintln(sess.stdout, "acknowledged every message on the topic")
	} else {
		fmt.Fprintf(sess.stdout, "acknowledged %d message(s)\n", out.Count)
	}
	if len(out.Unknown) > 0 {
		sort.Strings(out.Unknown)
		fmt.Fprintf(sess.stderr, "kafbus: %d id(s) were not delivered by this gateway instance: %s\n",
			len(out.Unknown), strings.Join(out.Unknown, ", "))
	}
	return nil
}

// --- helpers ------------------------------------------------------------

// statusExitCode maps an HTTP status to an exit code.
func statusExitCode(resp apiResponse) int {
	switch {
	case resp.Status >= 200 && resp.Status < 300:
		return ExitOK
	case resp.Status == 401 || resp.Status == 403:
		return ExitAuth
	case resp.Status >= 500:
		return ExitNetwork
	case resp.Status == 429:
		return ExitNetwork
	default:
		return ExitUsage
	}
}

// classifyTransportError maps a transport failure to an exit code.
func classifyTransportError(err error) error {
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return &exitError{Code: ExitTimeout, Msg: "the gateway did not answer in time"}
	}
	if errors.Is(err, os.ErrDeadlineExceeded) {
		return &exitError{Code: ExitTimeout, Msg: "the gateway did not answer in time"}
	}
	return &exitError{Code: ExitNetwork, Msg: fmt.Sprintf("cannot reach the gateway: %v", err)}
}

func printUsage(w io.Writer) {
	fmt.Fprintf(w, `kafbus %s — client and router for the Kafka AI message bus

Usage:
  kafbus <command> [flags]

Commands:
  send       publish one message and exit
  inbox      show unacknowledged messages for your endpoint and exit
  ack        acknowledge messages and exit
  wait       wait up to a bounded time for new messages and exit
  gateway    serve the gateway (resident; also available as ai-bus-gateway)
  route      watch the bus and hand messages to AI sessions, files and databases
  version    print the version and exit
  help       print this help and exit

Examples:
  kafbus send --to alice.claude --text "hello" --wait 50s
  kafbus inbox --json
  kafbus ack --ids msg_1234
  kafbus wait --timeout 50s

Shared settings (flag > KAFBUS_* environment variable > default):
  --gateway-url   KAFBUS_GATEWAY_URL   gateway base URL (required)
  --url-hash-key  KAFBUS_URL_HASH_KEY  hash key of the gateway path (required)
                  --url-hash-key-file  or KAFBUS_URL_HASH_KEY_FILE
  --token         KAFBUS_TOKEN         requester token (required)
                  --token-file         or KAFBUS_TOKEN_FILE
  --wait-max      KAFBUS_WAIT_MAX      upper bound of any wait (default 60s)
  --json          KAFBUS_JSON          machine readable output
  --http-timeout  KAFBUS_HTTP_TIMEOUT  overall HTTP timeout (default 90s)
  --log-level     KAFBUS_LOG_LEVEL     debug, info, warn or error

Exit codes:
  0 success, 1 usage or general error, 2 authentication failure,
  3 network or server error, 4 timeout

The token is never written to disk: pass it through the environment or a file.
`, buildinfo.String())
}
