package config

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"strings"
	"time"
)

// Environment prefix of the gateway.
const GatewayEnvPrefix = "AIBUS"

// Settings is the complete gateway configuration table. Every entry is
// settable through a flag and an environment variable (CONFIG-6).
var Settings = []Setting{
	{Name: "listen", Default: "127.0.0.1:8080", Help: "address the gateway listens on"},
	{Name: "url-hash-key", Default: "", Secret: true, File: true, Help: "hash key that must appear in every external path (required)"},
	{Name: "token-map", Default: "", Help: "path to the JSON token map file (required unless --token-map-inline is given)"},
	{Name: "token-map-inline", Default: "", Secret: true, Help: "JSON token map given inline instead of a file"},
	{Name: "kafka-bootstrap", Default: "", Help: "comma separated Kafka bootstrap brokers (required)"},
	{Name: "kafka-username", Default: "", Secret: true, Help: "Kafka SASL username"},
	{Name: "kafka-password", Default: "", Secret: true, File: true, Help: "Kafka SASL password"},
	{Name: "kafka-ca", Default: "", Help: "path to the PEM CA bundle used to verify the broker"},
	{Name: "kafka-tls-cert", Default: "", Help: "path to the client certificate for mTLS"},
	{Name: "kafka-tls-key", Default: "", Secret: true, File: true, Help: "path to the client key for mTLS"},
	{Name: "kafka-sasl-mechanism", Default: "SCRAM-SHA-512", Help: "Kafka SASL mechanism: SCRAM-SHA-512, SCRAM-SHA-256, PLAIN or NONE"},
	{Name: "kafka-start-offset", Default: "earliest", Help: "where a new endpoint group starts reading: earliest or latest"},
	{Name: "topic", Default: "kafbus.v1", Help: "default Kafka topic"},
	{Name: "topic-pattern", Default: "kafbus.*", Help: "glob pattern of topics the gateway is allowed to touch"},
	{Name: "consumer-group-prefix", Default: "ai-bus-", Help: "prefix of the per-endpoint consumer group name"},
	{Name: "trusted-proxies", Default: "", Help: "comma separated CIDRs or IPs whose X-Forwarded-* headers are trusted"},
	{Name: "base-path", Default: "", Help: "path prefix the gateway is mounted under, e.g. /bus"},
	{Name: "wait-max", Default: "60s", Help: "upper bound of any wait"},
	{Name: "wait-default", Default: "30s", Help: "wait used when a send or wait does not give one"},
	{Name: "max-body-bytes", Default: "1048576", Help: "maximum accepted request body size"},
	{Name: "max-message-bytes", Default: "524288", Help: "maximum size of one message text"},
	{Name: "max-messages", Default: "100", Help: "maximum messages returned by one inbox or wait call"},
	{Name: "inbox-poll-window", Default: "2s", Help: "how long an inbox call may spend polling for already delivered messages"},
	{Name: "rate-limit-rps", Default: "0", Help: "per requester token rate limit in requests per second, 0 disables it"},
	{Name: "public-url", Default: "", Help: "public base URL of the gateway, e.g. https://bus.example.com"},
	{Name: "mcp-enabled", Default: "true", Kind: KindBool, Help: "enable the MCP and OAuth entrance"},
	{Name: "prompt-page-enabled", Default: "true", Kind: KindBool, Help: "enable the sandbox prompt page"},
	{Name: "tls-cert", Default: "", Help: "path to a certificate to serve TLS directly"},
	{Name: "tls-key", Default: "", Secret: true, File: true, Help: "path to the key to serve TLS directly"},
	{Name: "log-level", Default: "info", Help: "log level: debug, info, warn, error"},
	{Name: "log-format", Default: "json", Help: "log format: json or text"},
	{Name: "oauth-access-token-ttl", Default: "1h", Help: "lifetime of an issued OAuth access token"},
	{Name: "oauth-refresh-token-ttl", Default: "720h", Help: "lifetime of an issued OAuth refresh token"},
	{Name: "oauth-code-ttl", Default: "5m", Help: "lifetime of an OAuth authorization code"},
	{Name: "oauth-state-file", Default: "", Help: "file that keeps OAuth clients and hashed tokens across restarts; empty keeps them in memory only"},
	{Name: "shutdown-timeout", Default: "15s", Help: "graceful shutdown budget"},
}

// Config is the resolved gateway configuration.
type Config struct {
	Listen string

	URLHashKey string

	TokenMapPath   string
	TokenMapInline string

	KafkaBootstrap     []string
	KafkaUsername      string
	KafkaPassword      string
	KafkaCA            string
	KafkaTLSCert       string
	KafkaTLSKey        string
	KafkaSASLMechanism string
	KafkaStartOffset   string

	Topic               string
	TopicPattern        string
	ConsumerGroupPrefix string

	TrustedProxies []string
	BasePath       string

	WaitMax         time.Duration
	WaitDefault     time.Duration
	MaxBodyBytes    int64
	MaxMessageBytes int
	MaxMessages     int
	InboxPollWindow time.Duration
	RateLimitRPS    float64

	PublicURL         string
	MCPEnabled        bool
	PromptPageEnabled bool
	TLSCert           string
	TLSKey            string

	LogLevel  string
	LogFormat string

	OAuthAccessTokenTTL  time.Duration
	OAuthRefreshTokenTTL time.Duration
	OAuthCodeTTL         time.Duration
	OAuthStateFile       string

	ShutdownTimeout time.Duration

	// Sources records where each setting came from, for start-up logging.
	Sources map[string]Source
}

// Load resolves the gateway configuration from args (without the program name)
// and the environment.
func Load(prefix string, args []string, lookup LookupFunc, out io.Writer) (*Config, error) {
	fs := flag.NewFlagSet("kafbus-gateway", flag.ContinueOnError)
	fs.SetOutput(out)
	r := NewResolver(prefix, fs, Settings, lookup, out)
	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	if fs.NArg() > 0 {
		return nil, fmt.Errorf("unexpected arguments: %s", strings.Join(fs.Args(), " "))
	}
	cfg := &Config{Sources: map[string]Source{}}
	var err error
	var kafkaBootstrap, trustedProxies string
	// Strings.
	for name, dst := range map[string]*string{
		"listen":                &cfg.Listen,
		"url-hash-key":          &cfg.URLHashKey,
		"token-map":             &cfg.TokenMapPath,
		"token-map-inline":      &cfg.TokenMapInline,
		"kafka-bootstrap":       &kafkaBootstrap,
		"kafka-username":        &cfg.KafkaUsername,
		"kafka-password":        &cfg.KafkaPassword,
		"kafka-ca":              &cfg.KafkaCA,
		"kafka-tls-cert":        &cfg.KafkaTLSCert,
		"kafka-tls-key":         &cfg.KafkaTLSKey,
		"kafka-sasl-mechanism":  &cfg.KafkaSASLMechanism,
		"kafka-start-offset":    &cfg.KafkaStartOffset,
		"topic":                 &cfg.Topic,
		"topic-pattern":         &cfg.TopicPattern,
		"consumer-group-prefix": &cfg.ConsumerGroupPrefix,
		"trusted-proxies":       &trustedProxies,
		"base-path":             &cfg.BasePath,
		"public-url":            &cfg.PublicURL,
		"tls-cert":              &cfg.TLSCert,
		"tls-key":               &cfg.TLSKey,
		"oauth-state-file":      &cfg.OAuthStateFile,
		"log-level":             &cfg.LogLevel,
		"log-format":            &cfg.LogFormat,
	} {
		var s Source
		*dst, s, err = r.String(name)
		if err != nil {
			return nil, err
		}
		cfg.Sources[name] = s
	}

	// Booleans.
	for name, dst := range map[string]*bool{
		"mcp-enabled":         &cfg.MCPEnabled,
		"prompt-page-enabled": &cfg.PromptPageEnabled,
	} {
		var s Source
		*dst, s, err = r.Bool(name)
		if err != nil {
			return nil, err
		}
		cfg.Sources[name] = s
	}

	// Durations.
	for name, dst := range map[string]*time.Duration{
		"wait-max":                &cfg.WaitMax,
		"wait-default":            &cfg.WaitDefault,
		"inbox-poll-window":       &cfg.InboxPollWindow,
		"oauth-access-token-ttl":  &cfg.OAuthAccessTokenTTL,
		"oauth-refresh-token-ttl": &cfg.OAuthRefreshTokenTTL,
		"oauth-code-ttl":          &cfg.OAuthCodeTTL,
		"shutdown-timeout":        &cfg.ShutdownTimeout,
	} {
		var s Source
		*dst, s, err = r.Duration(name)
		if err != nil {
			return nil, err
		}
		cfg.Sources[name] = s
	}

	// Integers.
	var s Source
	cfg.MaxMessages, s, err = r.Int("max-messages")
	if err != nil {
		return nil, err
	}
	cfg.Sources["max-messages"] = s

	cfg.MaxMessageBytes, s, err = r.Int("max-message-bytes")
	if err != nil {
		return nil, err
	}
	cfg.Sources["max-message-bytes"] = s

	maxBody, s, err := r.Int("max-body-bytes")
	if err != nil {
		return nil, err
	}
	cfg.Sources["max-body-bytes"] = s
	cfg.MaxBodyBytes = int64(maxBody)

	cfg.RateLimitRPS, s, err = r.Float("rate-limit-rps")
	if err != nil {
		return nil, err
	}
	cfg.Sources["rate-limit-rps"] = s

	// Derived values.
	cfg.KafkaBootstrap = splitList(kafkaBootstrap)
	cfg.TrustedProxies = splitList(trustedProxies)
	cfg.BasePath = cfg.NormalizedBasePath()
	cfg.Topic = strings.TrimSpace(cfg.Topic)
	cfg.TopicPattern = strings.TrimSpace(cfg.TopicPattern)
	cfg.KafkaSASLMechanism = strings.ToUpper(strings.TrimSpace(cfg.KafkaSASLMechanism))
	cfg.KafkaStartOffset = strings.ToLower(strings.TrimSpace(cfg.KafkaStartOffset))
	cfg.LogLevel = strings.ToLower(strings.TrimSpace(cfg.LogLevel))
	cfg.LogFormat = strings.ToLower(strings.TrimSpace(cfg.LogFormat))
	if cfg.Topic == "" {
		cfg.Topic = "kafbus.v1"
	}
	if cfg.TopicPattern == "" {
		cfg.TopicPattern = cfg.Topic
	}
	return cfg, nil
}

func splitList(v string) []string {
	parts := strings.Split(v, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

// Validate checks the required settings and reports the first missing one with
// a message that names the setting and never its value (CONFIG-5).
func (c *Config) Validate() error {
	var missing []string
	if c.URLHashKey == "" {
		missing = append(missing, "--url-hash-key (AIBUS_URL_HASH_KEY)")
	}
	if len(c.KafkaBootstrap) == 0 {
		missing = append(missing, "--kafka-bootstrap (AIBUS_KAFKA_BOOTSTRAP)")
	}
	if c.TokenMapPath == "" && c.TokenMapInline == "" {
		missing = append(missing, "--token-map (AIBUS_TOKEN_MAP) or --token-map-inline (AIBUS_TOKEN_MAP_INLINE)")
	}
	if len(missing) > 0 {
		return fmt.Errorf("missing required configuration: %s", strings.Join(missing, ", "))
	}
	switch strings.ToUpper(c.KafkaSASLMechanism) {
	case "SCRAM-SHA-512", "SCRAM-SHA-256", "PLAIN":
		if c.KafkaPassword == "" {
			return fmt.Errorf("missing required configuration: --kafka-password (AIBUS_KAFKA_PASSWORD) is required for SASL mechanism %s", c.KafkaSASLMechanism)
		}
	case "NONE":
	default:
		return fmt.Errorf("invalid value for --kafka-sasl-mechanism: must be SCRAM-SHA-512, SCRAM-SHA-256, PLAIN or NONE")
	}
	if c.WaitDefault > c.WaitMax {
		return fmt.Errorf("--wait-default (%s) must not exceed --wait-max (%s)", c.WaitDefault, c.WaitMax)
	}
	if c.MaxMessages <= 0 {
		return fmt.Errorf("invalid value for --max-messages: must be positive")
	}
	if c.MaxBodyBytes < 1024 {
		return fmt.Errorf("invalid value for --max-body-bytes: must be at least 1024")
	}
	if c.MaxMessageBytes <= 0 || int64(c.MaxMessageBytes) > c.MaxBodyBytes {
		return fmt.Errorf("invalid value for --max-message-bytes: must be positive and not larger than --max-body-bytes")
	}
	return nil
}

// NormalizedBasePath returns the base path with a leading slash and no
// trailing slash, or "" when unset.
func (c *Config) NormalizedBasePath() string {
	p := strings.TrimSpace(c.BasePath)
	if p == "" || p == "/" {
		return ""
	}
	p = strings.TrimRight(p, "/")
	if !strings.HasPrefix(p, "/") {
		p = "/" + p
	}
	return p
}

// TokenMapJSON returns the token map document and whether it came from the
// inline setting.
func (c *Config) TokenMapJSON() ([]byte, bool) {
	if strings.TrimSpace(c.TokenMapInline) != "" {
		return []byte(c.TokenMapInline), true
	}
	return nil, false
}

// ResolveTokenMap validates the inline token map is JSON when used.
func (c *Config) ResolveTokenMap() error {
	if strings.TrimSpace(c.TokenMapInline) == "" {
		return nil
	}
	var probe any
	if err := json.Unmarshal([]byte(c.TokenMapInline), &probe); err != nil {
		return fmt.Errorf("invalid value for --token-map-inline (AIBUS_TOKEN_MAP_INLINE): not valid JSON")
	}
	return nil
}
