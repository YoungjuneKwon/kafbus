// Package gateway runs the Kafka AI message bus gateway. It is shared by
// "kafbus gateway serve" and the ai-bus-gateway binary.
package gateway

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/YoungjuneKwon/kafbus/internal/auth"
	"github.com/YoungjuneKwon/kafbus/internal/buildinfo"
	"github.com/YoungjuneKwon/kafbus/internal/bus"
	"github.com/YoungjuneKwon/kafbus/internal/config"
	"github.com/YoungjuneKwon/kafbus/internal/proxy"
	"github.com/YoungjuneKwon/kafbus/internal/redact"
	"github.com/YoungjuneKwon/kafbus/internal/server"
)

// Run serves until a stop signal arrives. name is the command shown in help
// texts. A leading "serve" is optional.
func Run(name string, args []string, stdout, stderr io.Writer) error {
	filtered := make([]string, 0, len(args))
	for _, a := range args {
		if a == "serve" && len(filtered) == 0 {
			continue
		}
		filtered = append(filtered, a)
	}
	for _, a := range filtered {
		switch a {
		case "--version", "-version", "-V":
			fmt.Fprintln(stdout, name, buildinfo.String())
			return nil
		case "--help", "-help", "-h":
			printUsage(stdout, name)
			return nil
		}
	}

	cfg, err := config.Load(config.GatewayEnvPrefix, filtered, nil, stderr)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			printUsage(stdout, name)
			return nil
		}
		return err
	}
	if err := cfg.Validate(); err != nil {
		return err
	}
	if err := cfg.ResolveTokenMap(); err != nil {
		return err
	}

	logger := newLogger(cfg, stderr)
	registry := redact.NewRegistry()
	registry.Add(cfg.URLHashKey)
	registry.Add(cfg.KafkaPassword)
	registry.Add(cfg.TLSKey)

	tokens, err := auth.LoadStore(cfg.TokenMapPath, cfg.TokenMapInline)
	if err != nil {
		return err
	}
	for _, secret := range tokens.Get().Secrets() {
		registry.Add(secret)
	}

	trusted, err := proxy.ParseTrusted(cfg.TrustedProxies)
	if err != nil {
		return err
	}

	kafka, err := bus.NewKafka(bus.KafkaConfig{
		Brokers:     cfg.KafkaBootstrap,
		Username:    cfg.KafkaUsername,
		Password:    cfg.KafkaPassword,
		CAFile:      cfg.KafkaCA,
		TLSCertFile: cfg.KafkaTLSCert,
		TLSKeyFile:  cfg.KafkaTLSKey,
		Mechanism:   cfg.KafkaSASLMechanism,
		ClientID:    "ai-bus-gateway",
		Debug:       cfg.LogLevel == "debug",
	}, logger)
	if err != nil {
		return err
	}
	defer kafka.Close()

	oauth := auth.NewOAuth(cfg.OAuthAccessTokenTTL, cfg.OAuthRefreshTokenTTL, cfg.OAuthCodeTTL)
	if cfg.OAuthStateFile != "" {
		if err := oauth.Persist(cfg.OAuthStateFile, func(err error) {
			logger.Error("OAuth state was not saved, a restart will drop recent connections", "error", err.Error())
		}); err != nil {
			return err
		}
	}

	handler := server.New(server.Options{
		OAuth:    oauth,
		Config:   cfg,
		Tokens:   tokens,
		Bus:      kafka,
		Logger:   logger,
		Registry: registry,
		Trusted:  trusted,
		Version:  buildinfo.Version,
	})

	httpServer := &http.Server{
		Addr:              cfg.Listen,
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		// A wait call may block for wait-max; writes must not be cut short.
		WriteTimeout: cfg.WaitMax + 30*time.Second,
		IdleTimeout:  120 * time.Second,
		ErrorLog:     slog.NewLogLogger(logger.Handler(), slog.LevelWarn),
	}

	logStartup(logger, cfg, trusted)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	errCh := make(chan error, 1)
	go func() {
		var listenErr error
		if cfg.TLSCert != "" && cfg.TLSKey != "" {
			listenErr = httpServer.ListenAndServeTLS(cfg.TLSCert, cfg.TLSKey)
		} else {
			listenErr = httpServer.ListenAndServe()
		}
		if listenErr != nil && !errors.Is(listenErr, http.ErrServerClosed) {
			errCh <- listenErr
		}
	}()

	// SIGHUP reloads the token map so tokens can be rotated without a restart
	// (GW-AUTH-5).
	hup := make(chan os.Signal, 1)
	signal.Notify(hup, syscall.SIGHUP)
	defer signal.Stop(hup)
	go func() {
		for range hup {
			if err := tokens.Reload(); err != nil {
				logger.Error("token map reload failed", "error", err.Error())
				continue
			}
			for _, secret := range tokens.Get().Secrets() {
				registry.Add(secret)
			}
			logger.Info("token map reloaded", "endpoints", len(tokens.Get().Endpoints()))
		}
	}()

	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
	}

	logger.Info("shutting down")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	if err := httpServer.Shutdown(shutdownCtx); err != nil {
		logger.Error("graceful shutdown failed", "error", err.Error())
		return err
	}
	logger.Info("stopped")
	return nil
}

func newLogger(cfg *config.Config, out io.Writer) *slog.Logger {
	level := slog.LevelInfo
	switch strings.ToLower(cfg.LogLevel) {
	case "debug":
		level = slog.LevelDebug
	case "warn", "warning":
		level = slog.LevelWarn
	case "error":
		level = slog.LevelError
	}
	opts := &slog.HandlerOptions{Level: level}
	var base slog.Handler
	if cfg.LogFormat == "text" {
		base = slog.NewTextHandler(out, opts)
	} else {
		base = slog.NewJSONHandler(out, opts)
	}
	registry := redact.NewRegistry()
	registry.Add(cfg.URLHashKey)
	registry.Add(cfg.KafkaPassword)
	return slog.New(redact.NewHandler(base, registry))
}

// logStartup records the effective configuration with secret values masked.
func logStartup(logger *slog.Logger, cfg *config.Config, trusted *proxy.List) {
	logger.Info("starting ai-bus-gateway",
		"version", buildinfo.String(),
		"listen", cfg.Listen,
		"topic", cfg.Topic,
		"topic_pattern", cfg.TopicPattern,
		"wait_max", cfg.WaitMax.String(),
		"wait_default", cfg.WaitDefault.String(),
		"base_path", cfg.BasePath,
		"trusted_proxies", trusted.Len(),
		"mcp_enabled", cfg.MCPEnabled,
		"prompt_page_enabled", cfg.PromptPageEnabled,
		"kafka_sasl_mechanism", cfg.KafkaSASLMechanism,
		"hash_key_source", string(cfg.Sources["url-hash-key"]),
		"kafka_password_source", string(cfg.Sources["kafka-password"]),
		"oauth_state_saved", cfg.OAuthStateFile != "",
		"token_map_source", string(cfg.Sources["token-map"]),
	)
}

func printUsage(w io.Writer, name string) {
	fmt.Fprintf(w, `%[1]s %[2]s

Usage:
  %[1]s [serve] [flags]

Every setting can be given as a flag or as an environment variable; a flag wins
over the environment variable, which wins over the default. Run
"%[1]s --help" after reading deploy/ for a complete example.

Required:
  --url-hash-key (AIBUS_URL_HASH_KEY)      hash key of every external path
  --kafka-bootstrap (AIBUS_KAFKA_BOOTSTRAP) comma separated brokers
  --token-map (AIBUS_TOKEN_MAP)            JSON token map file
    or --token-map-inline (AIBUS_TOKEN_MAP_INLINE)

Common flags:
  --listen 127.0.0.1:8080
  --topic kafbus.v1
  --trusted-proxies 127.0.0.1/32
  --public-url https://bus.example.com
  --log-level info

Secrets may be read from a file with the matching -file flag, for example
--kafka-password-file or AIBUS_KAFKA_PASSWORD_FILE.

Flags:
`, name, buildinfo.String())
	fs := flag.NewFlagSet("help", flag.ContinueOnError)
	fs.SetOutput(w)
	for _, s := range config.Settings {
		def := s.Default
		if s.Secret {
			def = ""
		}
		if def != "" {
			fmt.Fprintf(w, "  --%s (default %s)\n      %s\n", s.Name, def, s.Help)
		} else {
			fmt.Fprintf(w, "  --%s\n      %s\n", s.Name, s.Help)
		}
		if s.File {
			fmt.Fprintf(w, "  --%s-file\n      read --%s from a file\n", s.Name, s.Name)
		}
	}
	fmt.Fprintf(w, "  --version\n      print the version and exit\n")
}
