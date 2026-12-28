package cli

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"syscall"
	"time"

	"github.com/YoungjuneKwon/kafbus/internal/buildinfo"
	"github.com/YoungjuneKwon/kafbus/internal/bus"
	"github.com/YoungjuneKwon/kafbus/internal/config"
	"github.com/YoungjuneKwon/kafbus/internal/redact"
	"github.com/YoungjuneKwon/kafbus/internal/route"
)

// routeSettings configure "kafbus route" (KAFBUS_ROUTE_* or flags).
var routeSettings = []config.Setting{
	{Name: "rules", Help: "rule file, or a directory of .yaml rule files (required)"},
	{Name: "state-dir", Help: "directory of the ledger (default $XDG_STATE_HOME/kafbus-route)"},
	{Name: "topics", Default: `^kafbus\.`, Help: "regular expression of the topics to watch"},
	{Name: "group", Default: "ai-bus-route", Help: "consumer group that stores the read position"},
	{Name: "start", Default: "latest", Help: "where a new group starts: latest, earliest, an RFC 3339 time or an age such as 10m"},
	{Name: "dry-run", Default: "false", Kind: config.KindBool, Help: "print what would be done; no delivery, no reply, no stored position"},
	{Name: "until-end", Default: "false", Kind: config.KindBool, Help: "exit after the messages that are on the topics now"},
	{Name: "grace", Default: "30s", Help: "how long running work may continue after a stop signal"},
	{Name: "max-queue", Default: "1000", Help: "messages in progress before receiving pauses"},
	{Name: "max-agents", Default: "4", Help: "deliveries to AI sessions that may run at once, 0 is unlimited"},
	{Name: "claude-bin", Default: "claude", Help: "Claude Code executable"},
	{Name: "claude-home", Help: "Claude Code data directory (default $CLAUDE_CONFIG_DIR or ~/.claude)"},
	{Name: "opencode-url", Default: "http://127.0.0.1:4096", Help: "opencode server"},
	{Name: "kafka-bootstrap", Help: "comma separated Kafka brokers (required)"},
	{Name: "kafka-username", Secret: true, Help: "Kafka SASL username"},
	{Name: "kafka-password", Secret: true, File: true, Help: "Kafka SASL password"},
	{Name: "kafka-ca", Help: "PEM CA bundle used to verify the broker"},
	{Name: "kafka-tls-cert", Help: "client certificate for mTLS"},
	{Name: "kafka-tls-key", Help: "path to the client key for mTLS"},
	{Name: "kafka-sasl-mechanism", Default: "SCRAM-SHA-512", Help: "SCRAM-SHA-512, SCRAM-SHA-256, PLAIN or NONE"},
	{Name: "json", Default: "false", Kind: config.KindBool, Help: "status: print JSON"},
	{Name: "log-level", Default: "info", Help: "log level: debug, info, warn, error"},
}

type routeOptions struct {
	str   map[string]string
	bools map[string]bool
	args  []string
}

func parseRoute(command string, args []string, stderr io.Writer) (*routeOptions, error) {
	fs := flag.NewFlagSet("kafbus route "+command, flag.ContinueOnError)
	r := config.NewResolver("KAFBUS_ROUTE", fs, routeSettings, nil, stderr)
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil, &exitError{Code: ExitOK}
		}
		return nil, usageError("%v", err)
	}
	o := &routeOptions{str: map[string]string{}, bools: map[string]bool{}, args: fs.Args()}
	for _, s := range routeSettings {
		var err error
		if s.Kind == config.KindBool {
			o.bools[s.Name], _, err = r.Bool(s.Name)
		} else {
			o.str[s.Name], _, err = r.String(s.Name)
		}
		if err != nil {
			return nil, usageError("%v", err)
		}
	}
	home, _ := os.UserHomeDir()
	if o.str["state-dir"] == "" {
		base := os.Getenv("XDG_STATE_HOME")
		if base == "" {
			base = filepath.Join(home, ".local", "state")
		}
		o.str["state-dir"] = filepath.Join(base, "kafbus-route")
	}
	if o.str["claude-home"] == "" {
		if o.str["claude-home"] = os.Getenv("CLAUDE_CONFIG_DIR"); o.str["claude-home"] == "" {
			o.str["claude-home"] = filepath.Join(home, ".claude")
		}
	}
	if o.str["rules"] == "" && command != "status" {
		return nil, usageError("missing required configuration: --rules (KAFBUS_ROUTE_RULES)")
	}
	return o, nil
}

const routeUsage = `Usage:
  kafbus route run       watch the bus and apply the rules (stays resident)
  kafbus route check     validate the rules and exit
  kafbus route status    show whether the router runs, what it works on and what failed
  kafbus route sessions  show which sessions each rule finds right now

Run any of them with --help for its flags. Every flag can also be given as
KAFBUS_ROUTE_<NAME>. The rule language is described in docs/ROUTE.md.
`

func runRoute(args []string, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		return usageError("route needs a command\n\n%s", routeUsage)
	}
	switch args[0] {
	case "help", "-h", "--help":
		fmt.Fprint(stdout, routeUsage)
		return nil
	case "run", "check", "sessions", "status":
	default:
		return usageError("unknown route command %q\n\n%s", args[0], routeUsage)
	}
	o, err := parseRoute(args[0], args[1:], stderr)
	if err != nil {
		return err
	}
	if len(o.args) > 0 {
		return usageError("unexpected argument %q", o.args[0])
	}
	if args[0] == "status" {
		return routeStatus(o, stdout)
	}
	rules, err := route.LoadPath(o.str["rules"])
	if err != nil {
		return usageError("%v", err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if args[0] == "check" {
		fmt.Fprintf(stdout, "%d rule(s) are valid\n", len(rules))
		return nil
	}

	var level slog.Level
	if err := level.UnmarshalText([]byte(o.str["log-level"])); err != nil {
		return usageError("invalid value for --log-level")
	}
	registry := redact.NewRegistry()
	registry.Add(o.str["kafka-password"])
	log := slog.New(redact.NewHandler(slog.NewJSONHandler(stderr, &slog.HandlerOptions{Level: level}), registry))

	ledger, err := route.OpenLedger(filepath.Join(o.str["state-dir"], "ledger.db"))
	if err != nil {
		return fmt.Errorf("cannot open the ledger: %w", err)
	}
	defer ledger.Close()
	claude := &route.Claude{Home: o.str["claude-home"], Bin: o.str["claude-bin"], Led: ledger}
	opencode := &route.Opencode{URL: o.str["opencode-url"]}

	if args[0] == "sessions" {
		if err := claude.Refresh(ctx); err != nil {
			return err
		}
		return route.Explain(ctx, stdout, rules, claude, opencode)
	}
	return routeRun(ctx, o, ledger, claude, opencode, log, stdout)
}

func routeStatus(o *routeOptions, stdout io.Writer) error {
	dir := o.str["state-dir"]
	s, err := route.ReadStatus(dir)
	if err != nil {
		return usageError("no router has run with --state-dir %s", dir)
	}
	// The running router holds the lock.
	if f, err := os.OpenFile(filepath.Join(dir, "lock"), os.O_RDWR, 0); err == nil {
		s.Running = syscall.Flock(int(f.Fd()), syscall.LOCK_SH|syscall.LOCK_NB) != nil
		f.Close()
	}
	if err := s.Print(stdout, o.bools["json"]); err != nil {
		return err
	}
	if !s.Running {
		return &exitError{Code: ExitUsage}
	}
	return nil
}

func routeRun(ctx context.Context, o *routeOptions, ledger *route.Ledger, claude *route.Claude, opencode *route.Opencode, log *slog.Logger, stdout io.Writer) error {
	// Go code runs on one thread at a time; waiting costs none.
	runtime.GOMAXPROCS(1)
	dry := o.bools["dry-run"]
	if !dry {
		// Two routers on one ledger would both see a message as new.
		lock, err := os.OpenFile(filepath.Join(o.str["state-dir"], "lock"), os.O_CREATE|os.O_RDWR, 0o600)
		if err != nil {
			return err
		}
		defer lock.Close()
		if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
			return usageError("another router is using %s", o.str["state-dir"])
		}
	}
	grace, err := route.ParseDuration(o.str["grace"])
	if err != nil {
		return usageError("invalid value for --grace")
	}
	var maxQueue int
	if _, err := fmt.Sscan(o.str["max-queue"], &maxQueue); err != nil || maxQueue < 1 {
		return usageError("invalid value for --max-queue")
	}
	var maxAgents int
	if _, err := fmt.Sscan(o.str["max-agents"], &maxAgents); err != nil || maxAgents < 0 {
		return usageError("invalid value for --max-agents")
	}
	stream := bus.StreamConfig{Topics: o.str["topics"], Group: o.str["group"], Start: o.str["start"]}
	if stream.Start != "latest" && stream.Start != "earliest" {
		if at, err := time.Parse(time.RFC3339, stream.Start); err == nil {
			stream.StartAt = at
		} else if age, err := route.ParseDuration(stream.Start); err == nil {
			stream.StartAt = time.Now().Add(-age)
		} else {
			return usageError("invalid value for --start")
		}
	}
	if dry {
		stream.Group = ""
	}
	if o.str["kafka-bootstrap"] == "" {
		return usageError("missing required configuration: --kafka-bootstrap (KAFBUS_ROUTE_KAFKA_BOOTSTRAP)")
	}
	kafka, err := bus.NewKafka(bus.KafkaConfig{
		Brokers: strings.Split(o.str["kafka-bootstrap"], ","), Username: o.str["kafka-username"], Password: o.str["kafka-password"],
		CAFile: o.str["kafka-ca"], TLSCertFile: o.str["kafka-tls-cert"], TLSKeyFile: o.str["kafka-tls-key"],
		Mechanism: o.str["kafka-sasl-mechanism"], ClientID: "kafbus-route", Debug: o.str["log-level"] == "debug",
	}, log)
	if err != nil {
		return err
	}
	defer kafka.Close()

	started := time.Now()
	if err := claude.Refresh(ctx); err != nil {
		return err
	}
	log.Info("session journals read", "took", time.Since(started).Round(time.Millisecond).String())

	var until map[string]map[int32]int64
	if o.bools["until-end"] {
		re, err := regexp.Compile(stream.Topics)
		if err != nil {
			return usageError("invalid value for --topics: %v", err)
		}
		topics, err := kafka.Topics(ctx, re)
		if err != nil {
			return err
		}
		until = map[string]map[int32]int64{}
		for _, t := range topics {
			if until[t], err = kafka.Pending(ctx, t); err != nil {
				return err
			}
		}
	}
	source, err := kafka.Stream(ctx, stream)
	if err != nil {
		return err
	}
	defer source.Close()

	hup := make(chan os.Signal, 1)
	signal.Notify(hup, syscall.SIGHUP)
	defer signal.Stop(hup)
	reload := make(chan struct{})
	go func() {
		for range hup {
			reload <- struct{}{}
		}
	}()
	watcher := &route.Watcher{Path: o.str["rules"]}
	watcher.Changed()
	engine := &route.Engine{
		Source: source, Publish: kafka.Publish, Led: ledger, Claude: claude, Opencode: opencode,
		StateDir: o.str["state-dir"], Log: log,
		Load:    func() ([]*route.Rule, error) { return route.LoadPath(o.str["rules"]) },
		Changed: watcher.Changed, Reload: reload, Grace: grace, MaxQueue: maxQueue, MaxAgents: maxAgents,
		Version: buildinfo.Version, DryRun: dry, Plan: stdout, Until: until,
	}
	return engine.Run(ctx)
}
