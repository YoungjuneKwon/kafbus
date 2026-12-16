package config

import (
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func lookupFrom(values map[string]string) LookupFunc {
	return func(name string) (string, bool) {
		v, ok := values[name]
		return v, ok
	}
}

func load(t *testing.T, args []string, env map[string]string) *Config {
	t.Helper()
	cfg, err := Load(GatewayEnvPrefix, args, lookupFrom(env), io.Discard)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	return cfg
}

func TestPrecedenceDefaultEnvFlag(t *testing.T) {
	env := map[string]string{
		"AIBUS_WAIT_MAX":         "11s",
		"AIBUS_LISTEN":           "0.0.0.0:9999",
		"AIBUS_TOPIC":            "env.topic",
		"AIBUS_MCP_ENABLED":      "false",
		"AIBUS_URL_HASH_KEY":     "env-hash-key-value",
		"AIBUS_KAFKA_BOOTSTRAP":  "broker-one:9092, broker-two:9092",
		"AIBUS_TOKEN_MAP_INLINE": `{"tokens":[{"token":"t","endpoint":"e"}]}`,
	}

	// defaults
	cfg := load(t, nil, map[string]string{})
	if cfg.WaitMax != 60*time.Second || cfg.Listen != "127.0.0.1:8080" || cfg.Topic != "ai.bus.v1" {
		t.Fatalf("defaults = %s %s %s", cfg.WaitMax, cfg.Listen, cfg.Topic)
	}
	if !cfg.MCPEnabled || !cfg.PromptPageEnabled {
		t.Fatalf("default toggles = %v %v", cfg.MCPEnabled, cfg.PromptPageEnabled)
	}

	// environment wins over defaults
	cfg = load(t, nil, env)
	if cfg.WaitMax != 11*time.Second || cfg.Listen != "0.0.0.0:9999" || cfg.Topic != "env.topic" {
		t.Fatalf("env = %s %s %s", cfg.WaitMax, cfg.Listen, cfg.Topic)
	}
	if cfg.MCPEnabled {
		t.Fatalf("env toggle not applied")
	}
	if len(cfg.KafkaBootstrap) != 2 || cfg.KafkaBootstrap[1] != "broker-two:9092" {
		t.Fatalf("bootstrap = %v", cfg.KafkaBootstrap)
	}

	// flags win over the environment
	cfg = load(t, []string{
		"--wait-max", "3s",
		"--listen=127.0.0.1:1234",
		"--topic", "flag.topic",
		"--mcp-enabled=true",
	}, env)
	if cfg.WaitMax != 3*time.Second || cfg.Listen != "127.0.0.1:1234" || cfg.Topic != "flag.topic" {
		t.Fatalf("flags = %s %s %s", cfg.WaitMax, cfg.Listen, cfg.Topic)
	}
	if !cfg.MCPEnabled {
		t.Fatalf("flag toggle did not win")
	}
	if cfg.Sources["wait-max"] != SourceFlag {
		t.Fatalf("source = %v", cfg.Sources["wait-max"])
	}
}

func TestSecretFileOptions(t *testing.T) {
	dir := t.TempDir()
	write := func(name, content string) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
		return path
	}
	hashPath := write("hash", "hash-from-file\n")
	passwordPath := write("pw", "password-from-file\n")

	cfg := load(t, []string{
		"--url-hash-key-file", hashPath,
		"--kafka-password-file", passwordPath,
	}, nil)
	if cfg.URLHashKey != "hash-from-file" {
		t.Fatalf("url hash key = %q", cfg.URLHashKey)
	}
	if cfg.KafkaPassword != "password-from-file" {
		t.Fatalf("password = %q", cfg.KafkaPassword)
	}
	if cfg.Sources["url-hash-key"] != SourceFlagFile {
		t.Fatalf("source = %v", cfg.Sources["url-hash-key"])
	}

	// the environment form works as well
	cfg = load(t, nil, map[string]string{
		"AIBUS_URL_HASH_KEY_FILE":   hashPath,
		"AIBUS_KAFKA_PASSWORD_FILE": passwordPath,
	})
	if cfg.URLHashKey != "hash-from-file" || cfg.KafkaPassword != "password-from-file" {
		t.Fatalf("env files not read")
	}
	if cfg.Sources["kafka-password"] != SourceEnvFile {
		t.Fatalf("source = %v", cfg.Sources["kafka-password"])
	}

	// a missing file is reported by name, not by value
	if _, err := Load("AIBUS", []string{"--url-hash-key-file", filepath.Join(dir, "missing")}, lookupFrom(nil), io.Discard); err == nil {
		t.Fatalf("missing secret file accepted")
	} else if strings.Contains(err.Error(), "hash-from-file") {
		t.Fatalf("error leaked a secret value: %v", err)
	}
}

func TestMissingRequiredSettings(t *testing.T) {
	cfg := load(t, nil, map[string]string{})
	err := cfg.Validate()
	if err == nil {
		t.Fatalf("empty configuration accepted")
	}
	msg := err.Error()
	for _, want := range []string{"--url-hash-key", "AIBUS_URL_HASH_KEY", "--kafka-bootstrap", "--token-map"} {
		if !strings.Contains(msg, want) {
			t.Fatalf("error %q lacks %q", msg, want)
		}
	}

	// SASL mechanisms require a password
	cfg = load(t, nil, map[string]string{
		"AIBUS_URL_HASH_KEY":     "hash",
		"AIBUS_KAFKA_BOOTSTRAP":  "broker:9092",
		"AIBUS_TOKEN_MAP_INLINE": `{"tokens":[{"token":"t","endpoint":"e"}]}`,
	})
	if err := cfg.Validate(); err == nil || !strings.Contains(err.Error(), "--kafka-password") {
		t.Fatalf("SASL without password = %v", err)
	}

	// NONE needs no password
	cfg = load(t, []string{"--kafka-sasl-mechanism", "none"}, map[string]string{
		"AIBUS_URL_HASH_KEY":     "hash",
		"AIBUS_KAFKA_BOOTSTRAP":  "broker:9092",
		"AIBUS_TOKEN_MAP_INLINE": `{"tokens":[{"token":"t","endpoint":"e"}]}`,
	})
	if err := cfg.Validate(); err != nil {
		t.Fatalf("NONE mechanism rejected: %v", err)
	}

	// inline token map must be JSON
	cfg = load(t, []string{"--token-map-inline", "not json"}, map[string]string{
		"AIBUS_URL_HASH_KEY":    "hash",
		"AIBUS_KAFKA_BOOTSTRAP": "broker:9092",
	})
	if err := cfg.ResolveTokenMap(); err == nil {
		t.Fatalf("invalid inline token map accepted")
	}
}

func TestInvalidValues(t *testing.T) {
	if _, err := Load("AIBUS", []string{"--wait-max", "soon"}, lookupFrom(nil), io.Discard); err == nil {
		t.Fatalf("invalid duration accepted")
	}
	if _, err := Load("AIBUS", []string{"--mcp-enabled", "maybe"}, lookupFrom(nil), io.Discard); err == nil {
		t.Fatalf("invalid bool accepted")
	}
	if _, err := Load("AIBUS", []string{"--max-messages", "many"}, lookupFrom(nil), io.Discard); err == nil {
		t.Fatalf("invalid int accepted")
	}
	if _, err := Load("AIBUS", []string{"unexpected"}, lookupFrom(nil), io.Discard); err == nil {
		t.Fatalf("stray argument accepted")
	}
}

func TestDurationsAcceptBareSeconds(t *testing.T) {
	cfg := load(t, []string{"--wait-max", "30", "--wait-default", "10"}, nil)
	if cfg.WaitMax != 30*time.Second || cfg.WaitDefault != 10*time.Second {
		t.Fatalf("bare seconds = %s %s", cfg.WaitMax, cfg.WaitDefault)
	}
}

func TestSettingTableCoversRequiredItems(t *testing.T) {
	required := []string{
		"listen", "url-hash-key", "token-map", "token-map-inline", "kafka-bootstrap",
		"kafka-username", "kafka-password", "kafka-ca", "kafka-tls-cert", "kafka-tls-key",
		"kafka-sasl-mechanism", "topic", "topic-pattern", "consumer-group-prefix",
		"trusted-proxies", "base-path", "wait-max", "wait-default", "max-body-bytes",
		"rate-limit-rps", "public-url", "mcp-enabled", "prompt-page-enabled",
		"tls-cert", "tls-key", "log-level",
	}
	have := map[string]bool{}
	for _, s := range Settings {
		have[s.Name] = true
		if s.File && !s.Secret {
			t.Errorf("setting %s has a file option but is not marked secret", s.Name)
		}
	}
	for _, name := range required {
		if !have[name] {
			t.Errorf("setting %s is missing", name)
		}
	}
}

func TestBasePathNormalization(t *testing.T) {
	cases := map[string]string{
		"":       "",
		"/":      "",
		"bus":    "/bus",
		"/bus":   "/bus",
		"/bus/":  "/bus",
		" /bus ": "/bus",
	}
	for in, want := range cases {
		cfg := load(t, []string{"--base-path", in}, nil)
		if got := cfg.NormalizedBasePath(); got != want {
			t.Fatalf("base path %q = %q, want %q", in, got, want)
		}
	}
}
