package config

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// Config encapsulates all runtime configuration for drop-relay.
type Config struct {
	// Identity & Network
	Domain              string `yaml:"domain"`
	Hostname            string `yaml:"hostname"`
	PortHTTP            int    `yaml:"port_http"`
	APIKey              string `yaml:"api_key"`
	AllowInsecureNoAuth bool   `yaml:"allow_insecure_no_auth"`

	// Submission Authentication (Port 587)
	SMTPUser          string `yaml:"smtp_user"`
	SMTPPass          string `yaml:"smtp_pass"`
	SMTPPassGenerated bool   `yaml:"-"`

	// Submission Target for local relay dispatcher
	SubmissionHost           string        `yaml:"submission_host"`
	SubmissionTLSInsecure    bool          `yaml:"submission_tls_insecure"`
	SubmissionTLSInsecureSet bool          `yaml:"-"`
	DispatcherConcurrency    int           `yaml:"dispatcher_concurrency"`
	SMTPTimeout              time.Duration `yaml:"smtp_timeout"`

	// Readiness Daemon Checks (Postfix / OpenDKIM)
	OpenDKIMAddr       string `yaml:"opendkim_addr"`
	ReadyzCheckDaemons bool   `yaml:"readyz_check_daemons"`

	// Cryptography (DKIM)
	DKIMSelector string `yaml:"dkim_selector"`
	DKIMKeyPath  string `yaml:"dkim_key_path"`

	// Inbound Webhook (Port 25)
	InboundWebhookURL    string `yaml:"inbound_webhook_url"`
	RelayIntegritySecret string `yaml:"integrity_secret"`

	// Optional Upstream Smart-Host Relay
	UpstreamSmartHost string `yaml:"upstream_smart_host"`
	UpstreamAuthUser  string `yaml:"upstream_auth_user"`
	UpstreamAuthPass  string `yaml:"upstream_auth_pass"`

	// TLS Certificates
	TLSCertPath string `yaml:"tls_cert_path"`
	TLSKeyPath  string `yaml:"tls_key_path"`

	// Message Policy & Buffer
	MaxMessageSize      int64         `yaml:"max_message_size"`
	BufferType          string        `yaml:"buffer_type"` // "disk", "memory", or "redis"
	BufferCapacity      int           `yaml:"buffer_capacity"`
	ScheduledCapacity   int           `yaml:"scheduled_capacity"`
	MaxDeliveryAttempts int           `yaml:"max_delivery_attempts"`
	MaxScheduleHorizon  time.Duration `yaml:"max_schedule_horizon"`
	SpoolDir            string        `yaml:"spool_dir"`

	// Redis Config (if BufferType == "redis")
	RedisURL                    string        `yaml:"redis_url"`
	RedisStream                 string        `yaml:"redis_stream"`
	RedisGroup                  string        `yaml:"redis_group"`
	RedisClusterMode            bool          `yaml:"redis_cluster_mode"`
	RedisExternalConfigVerified bool          `yaml:"redis_external_config_verified"`
	RedisMaxBufferBytes         int64         `yaml:"redis_max_buffer_bytes"`
	RedisMaxScheduledBytes      int64         `yaml:"redis_max_scheduled_bytes"`
	RedisMaxDLQBytes            int64         `yaml:"redis_max_dlq_bytes"`
	RedisDLQMaxEntries          int           `yaml:"redis_dlq_max_entries"`
	RedisClaimMinIdle           time.Duration `yaml:"redis_claim_min_idle"`
	RedisPromoteInterval        time.Duration `yaml:"redis_promote_interval"`
	RedisPromoteBatchSize       int           `yaml:"redis_promote_batch_size"`
	RedisMaxDeliveries          int           `yaml:"redis_max_deliveries"`

	// Logging & Metrics
	LogLevel string `yaml:"log_level"`
}

// LoadOptions controls config discovery and runtime-specific defaults applied before YAML/env overrides.
type LoadOptions struct {
	SkipDefaultYAML           bool
	DefaultReadyzCheckDaemons bool
}

// Load loads the configuration from environment variables and an optional YAML config file path.
// Precedence: Defaults -> YAML file -> Environment variables.
func Load(configPath string) (*Config, error) {
	return LoadWithLoadOptions(configPath, LoadOptions{})
}

// LoadWithOptions loads configuration with control over whether the default config/config.yaml
// file is auto-discovered when configPath is empty (used by container entrypoint after export-env).
func LoadWithOptions(configPath string, skipDefaultYAML bool) (*Config, error) {
	return LoadWithLoadOptions(configPath, LoadOptions{SkipDefaultYAML: skipDefaultYAML})
}

// LoadWithLoadOptions loads configuration using explicit LoadOptions.
func LoadWithLoadOptions(configPath string, opts LoadOptions) (*Config, error) {
	cfg := &Config{
		Domain:                "example.com",
		Hostname:              "mail.example.com",
		PortHTTP:              8080,
		APIKey:                "",
		AllowInsecureNoAuth:   false,
		SMTPUser:              "relay_user",
		SMTPPass:              "",
		SubmissionHost:        "127.0.0.1:587",
		DispatcherConcurrency: 6,
		SMTPTimeout:           30 * time.Second,
		OpenDKIMAddr:          "127.0.0.1:8891",
		ReadyzCheckDaemons:    opts.DefaultReadyzCheckDaemons,
		DKIMSelector:          "relay",
		DKIMKeyPath:           "/etc/opendkim/keys/relay.private",
		InboundWebhookURL:     "",
		RelayIntegritySecret:  "",
		UpstreamSmartHost:     "",
		UpstreamAuthUser:      "",
		UpstreamAuthPass:      "",
		TLSCertPath:           "",
		TLSKeyPath:            "",
		MaxMessageSize:        26214400, // 25 MB
		BufferType:            "disk",
		BufferCapacity:        10000,
		ScheduledCapacity:     10000,
		MaxDeliveryAttempts:   5,
		MaxScheduleHorizon:    30 * 24 * time.Hour,
		SpoolDir:              "/var/spool/drop-relay",
		RedisURL:                    "redis://127.0.0.1:6379",
		RedisStream:                 "drop_relay_spool",
		RedisGroup:                  "relay_workers",
		RedisClusterMode:            false,
		RedisExternalConfigVerified: false,
		RedisMaxBufferBytes:         134217728, // 128 MiB (bucket "stream")
		RedisMaxScheduledBytes:      134217728, // 128 MiB (bucket "scheduled"; +25 MiB retry reserve)
		RedisMaxDLQBytes:            67108864,  // 64 MiB  (bucket "dlq"; 345 MiB total <= 75% of 512 MiB)
		RedisDLQMaxEntries:          10000,
		RedisClaimMinIdle:           90 * time.Second,
		RedisPromoteInterval:        500 * time.Millisecond,
		RedisPromoteBatchSize:       16,
		RedisMaxDeliveries:          0, // auto: max(MaxDeliveryAttempts*2, 10)
		LogLevel:                    "info",
	}

	// 1. Load YAML file if explicitly specified or auto-discovered
	if configPath != "" {
		if err := loadYAML(configPath, cfg); err != nil {
			return nil, fmt.Errorf("failed to parse config file: %w", err)
		}
	} else if !opts.SkipDefaultYAML {
		if _, err := os.Stat("config/config.yaml"); err == nil {
			if err := loadYAML("config/config.yaml", cfg); err != nil {
				return nil, fmt.Errorf("failed to parse default config.yaml: %w", err)
			}
		}
	}

	// 2. Override from Environment Variables (fail-fast on malformed numeric, bool, or duration values)
	if v := strings.TrimSpace(os.Getenv("RELAY_DOMAIN")); v != "" {
		cfg.Domain = v
	}
	if v := strings.TrimSpace(os.Getenv("RELAY_HOSTNAME")); v != "" {
		cfg.Hostname = v
	} else if cfg.Hostname == "mail.example.com" && cfg.Domain != "example.com" {
		cfg.Hostname = "mail." + cfg.Domain
	}

	if v, ok, err := parseEnvInt("RELAY_PORT_HTTP", 1, 65535); err != nil {
		return nil, err
	} else if ok {
		cfg.PortHTTP = v
	}
	if v := strings.TrimSpace(os.Getenv("RELAY_API_KEY")); v != "" {
		cfg.APIKey = v
	}
	if v, ok, err := parseEnvBool("ALLOW_INSECURE_NO_AUTH"); err != nil {
		return nil, err
	} else if ok {
		cfg.AllowInsecureNoAuth = v
	}

	if v := strings.TrimSpace(os.Getenv("SMTP_USER")); v != "" {
		cfg.SMTPUser = v
	}
	if v := strings.TrimSpace(os.Getenv("SMTP_PASS")); v != "" {
		cfg.SMTPPass = v
	}
	if v := strings.TrimSpace(os.Getenv("SUBMISSION_HOST")); v != "" {
		cfg.SubmissionHost = v
	}
	if v, ok, err := parseEnvBool("SUBMISSION_TLS_INSECURE"); err != nil {
		return nil, err
	} else if ok {
		cfg.SubmissionTLSInsecure = v
		cfg.SubmissionTLSInsecureSet = true
	}
	if v, ok, err := parseEnvInt("DISPATCHER_CONCURRENCY", 1, 0); err != nil {
		return nil, err
	} else if ok {
		cfg.DispatcherConcurrency = v
	}
	if v, ok, err := parseEnvDuration("SMTP_TIMEOUT"); err != nil {
		return nil, err
	} else if ok {
		cfg.SMTPTimeout = v
	}
	if v := strings.TrimSpace(os.Getenv("OPENDKIM_ADDR")); v != "" {
		cfg.OpenDKIMAddr = v
	}
	if v, ok, err := parseEnvBool("READYZ_CHECK_DAEMONS"); err != nil {
		return nil, err
	} else if ok {
		cfg.ReadyzCheckDaemons = v
	}

	if v := strings.TrimSpace(os.Getenv("DKIM_SELECTOR")); v != "" {
		cfg.DKIMSelector = v
	}
	if v := strings.TrimSpace(os.Getenv("DKIM_KEY_PATH")); v != "" {
		cfg.DKIMKeyPath = v
	}

	if v := strings.TrimSpace(os.Getenv("INBOUND_WEBHOOK_URL")); v != "" {
		cfg.InboundWebhookURL = v
	}
	if v := strings.TrimSpace(os.Getenv("RELAY_INTEGRITY_SECRET")); v != "" {
		cfg.RelayIntegritySecret = v
	}

	if v := strings.TrimSpace(os.Getenv("UPSTREAM_SMART_HOST")); v != "" {
		cfg.UpstreamSmartHost = v
	}
	if v := strings.TrimSpace(os.Getenv("UPSTREAM_AUTH_USER")); v != "" {
		cfg.UpstreamAuthUser = v
	}
	if v := strings.TrimSpace(os.Getenv("UPSTREAM_AUTH_PASS")); v != "" {
		cfg.UpstreamAuthPass = v
	}

	if v := strings.TrimSpace(os.Getenv("TLS_CERT_PATH")); v != "" {
		cfg.TLSCertPath = v
	}
	if v := strings.TrimSpace(os.Getenv("TLS_KEY_PATH")); v != "" {
		cfg.TLSKeyPath = v
	}

	if v, ok, err := parseEnvInt64("MAX_MESSAGE_SIZE", 1); err != nil {
		return nil, err
	} else if ok {
		cfg.MaxMessageSize = v
	}

	if v := strings.TrimSpace(os.Getenv("BUFFER_TYPE")); v != "" {
		cfg.BufferType = strings.ToLower(v)
	}
	if v, ok, err := parseEnvInt("BUFFER_CAPACITY", 1, 0); err != nil {
		return nil, err
	} else if ok {
		cfg.BufferCapacity = v
	}
	if v, ok, err := parseEnvInt("SCHEDULED_CAPACITY", 1, 0); err != nil {
		return nil, err
	} else if ok {
		cfg.ScheduledCapacity = v
	}
	if v, ok, err := parseEnvInt("MAX_DELIVERY_ATTEMPTS", 1, 0); err != nil {
		return nil, err
	} else if ok {
		cfg.MaxDeliveryAttempts = v
	}
	if v, ok, err := parseEnvDuration("MAX_SCHEDULE_HORIZON"); err != nil {
		return nil, err
	} else if ok {
		cfg.MaxScheduleHorizon = v
	}
	if v := strings.TrimSpace(os.Getenv("RELAY_SPOOL_DIR")); v != "" {
		cfg.SpoolDir = v
	} else if v := strings.TrimSpace(os.Getenv("SPOOL_DIR")); v != "" {
		cfg.SpoolDir = v
	}

	if v := strings.TrimSpace(os.Getenv("REDIS_URL")); v != "" {
		cfg.RedisURL = v
	}
	if v := strings.TrimSpace(os.Getenv("REDIS_STREAM")); v != "" {
		cfg.RedisStream = v
	}
	if v := strings.TrimSpace(os.Getenv("REDIS_GROUP")); v != "" {
		cfg.RedisGroup = v
	}
	if v, ok, err := parseEnvBool("REDIS_CLUSTER_MODE"); err != nil {
		return nil, err
	} else if ok {
		cfg.RedisClusterMode = v
	}
	if v, ok, err := parseEnvBool("REDIS_EXTERNAL_CONFIG_VERIFIED"); err != nil {
		return nil, err
	} else if ok {
		cfg.RedisExternalConfigVerified = v
	}
	if v, ok, err := parseEnvInt64("REDIS_MAX_BUFFER_BYTES", 1); err != nil {
		return nil, err
	} else if ok {
		cfg.RedisMaxBufferBytes = v
	}
	if v, ok, err := parseEnvInt64("REDIS_MAX_SCHEDULED_BYTES", 1); err != nil {
		return nil, err
	} else if ok {
		cfg.RedisMaxScheduledBytes = v
	}
	if v, ok, err := parseEnvInt64("REDIS_MAX_DLQ_BYTES", 1); err != nil {
		return nil, err
	} else if ok {
		cfg.RedisMaxDLQBytes = v
	}
	if v, ok, err := parseEnvInt("REDIS_DLQ_MAX_ENTRIES", 1, 0); err != nil {
		return nil, err
	} else if ok {
		cfg.RedisDLQMaxEntries = v
	}
	if v, ok, err := parseEnvDuration("REDIS_CLAIM_MIN_IDLE"); err != nil {
		return nil, err
	} else if ok {
		cfg.RedisClaimMinIdle = v
	}
	if v, ok, err := parseEnvDuration("REDIS_PROMOTE_INTERVAL"); err != nil {
		return nil, err
	} else if ok {
		cfg.RedisPromoteInterval = v
	}
	if v, ok, err := parseEnvInt("REDIS_PROMOTE_BATCH_SIZE", 1, 0); err != nil {
		return nil, err
	} else if ok {
		cfg.RedisPromoteBatchSize = v
	}
	if v, ok, err := parseEnvInt("REDIS_MAX_DELIVERIES", 0, 0); err != nil {
		return nil, err
	} else if ok {
		cfg.RedisMaxDeliveries = v
	}

	if v := strings.TrimSpace(os.Getenv("LOG_LEVEL")); v != "" {
		cfg.LogLevel = strings.ToLower(v)
	}

	// 3. Normalize and validate complete configuration before applying secret defaults
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	// 4. Fallbacks and ephemeral secrets generation
	if cfg.SMTPPass == "" {
		cfg.SMTPPass = generateRandomHex(16)
		cfg.SMTPPassGenerated = true
	}
	if cfg.RelayIntegritySecret == "" {
		cfg.RelayIntegritySecret = generateRandomHex(32)
	}

	return cfg, nil
}

// Validate enforces invariants on the merged YAML + environment configuration.
func (c *Config) Validate() error {
	c.Domain = strings.TrimSpace(c.Domain)
	c.Hostname = strings.TrimSpace(c.Hostname)
	c.SMTPUser = strings.TrimSpace(c.SMTPUser)
	c.DKIMSelector = strings.TrimSpace(c.DKIMSelector)
	c.BufferType = strings.ToLower(strings.TrimSpace(c.BufferType))
	c.LogLevel = strings.ToLower(strings.TrimSpace(c.LogLevel))

	if c.Domain == "" {
		return fmt.Errorf("invalid config: domain must not be empty")
	}
	if c.Hostname == "" {
		return fmt.Errorf("invalid config: hostname must not be empty")
	}
	if c.SMTPUser == "" {
		return fmt.Errorf("invalid config: smtp_user must not be empty")
	}
	if c.DKIMSelector == "" {
		return fmt.Errorf("invalid config: dkim_selector must not be empty")
	}

	// Reject CR/LF/NUL control characters across all string config fields to prevent
	// Postfix/OpenDKIM template injection via mounted YAML or environment values.
	stringFields := []struct {
		name string
		val  string
	}{
		{"domain", c.Domain},
		{"hostname", c.Hostname},
		{"api_key", c.APIKey},
		{"smtp_user", c.SMTPUser},
		{"smtp_pass", c.SMTPPass},
		{"submission_host", c.SubmissionHost},
		{"opendkim_addr", c.OpenDKIMAddr},
		{"dkim_selector", c.DKIMSelector},
		{"dkim_key_path", c.DKIMKeyPath},
		{"inbound_webhook_url", c.InboundWebhookURL},
		{"integrity_secret", c.RelayIntegritySecret},
		{"upstream_smart_host", c.UpstreamSmartHost},
		{"upstream_auth_user", c.UpstreamAuthUser},
		{"upstream_auth_pass", c.UpstreamAuthPass},
		{"tls_cert_path", c.TLSCertPath},
		{"tls_key_path", c.TLSKeyPath},
		{"spool_dir", c.SpoolDir},
		{"redis_url", c.RedisURL},
		{"redis_stream", c.RedisStream},
		{"redis_group", c.RedisGroup},
	}
	for _, f := range stringFields {
		if strings.ContainsAny(f.val, "\r\n\x00") {
			return fmt.Errorf("invalid config: %s must not contain CR, LF, or NUL control characters", f.name)
		}
	}

	if c.PortHTTP < 1 || c.PortHTTP > 65535 {
		return fmt.Errorf("invalid RELAY_PORT_HTTP / port_http %d: must be between 1 and 65535", c.PortHTTP)
	}
	if c.DispatcherConcurrency <= 0 {
		return fmt.Errorf("invalid DISPATCHER_CONCURRENCY / dispatcher_concurrency %d: must be > 0", c.DispatcherConcurrency)
	}
	if c.SMTPTimeout <= 0 {
		return fmt.Errorf("invalid SMTP_TIMEOUT / smtp_timeout %s: must be > 0", c.SMTPTimeout)
	}
	if c.MaxMessageSize <= 0 {
		return fmt.Errorf("invalid MAX_MESSAGE_SIZE / max_message_size %d: must be > 0", c.MaxMessageSize)
	}
	if c.BufferCapacity <= 0 {
		return fmt.Errorf("invalid BUFFER_CAPACITY / buffer_capacity %d: must be > 0", c.BufferCapacity)
	}
	if c.ScheduledCapacity <= 0 {
		return fmt.Errorf("invalid SCHEDULED_CAPACITY / scheduled_capacity %d: must be > 0", c.ScheduledCapacity)
	}
	if c.MaxDeliveryAttempts <= 0 {
		return fmt.Errorf("invalid MAX_DELIVERY_ATTEMPTS / max_delivery_attempts %d: must be > 0", c.MaxDeliveryAttempts)
	}
	if c.MaxScheduleHorizon <= 0 {
		return fmt.Errorf("invalid MAX_SCHEDULE_HORIZON / max_schedule_horizon %s: must be > 0", c.MaxScheduleHorizon)
	}
	switch c.BufferType {
	case "disk", "memory", "redis":
	default:
		return fmt.Errorf("invalid BUFFER_TYPE / buffer_type %q: must be one of disk, memory, redis", c.BufferType)
	}
	switch c.LogLevel {
	case "debug", "info", "warn", "warning", "error":
	default:
		return fmt.Errorf("invalid LOG_LEVEL / log_level %q: must be one of debug, info, warn, error", c.LogLevel)
	}

	if err := validateRedisStreamNamespace(c.RedisStream); err != nil {
		return err
	}
	if strings.TrimSpace(c.RedisGroup) == "" {
		return fmt.Errorf("invalid config: redis_group must not be empty")
	}
	if isUnsupportedRedisSentinelURL(c.RedisURL) {
		return fmt.Errorf("invalid REDIS_URL / redis_url: Redis Sentinel is not supported in v0.3.0; use Standalone or Redis Cluster")
	}
	if c.RedisMaxBufferBytes <= 0 {
		return fmt.Errorf("invalid REDIS_MAX_BUFFER_BYTES / redis_max_buffer_bytes %d: must be > 0", c.RedisMaxBufferBytes)
	}
	if c.RedisMaxScheduledBytes <= 0 {
		return fmt.Errorf("invalid REDIS_MAX_SCHEDULED_BYTES / redis_max_scheduled_bytes %d: must be > 0", c.RedisMaxScheduledBytes)
	}
	if c.RedisMaxDLQBytes <= 0 {
		return fmt.Errorf("invalid REDIS_MAX_DLQ_BYTES / redis_max_dlq_bytes %d: must be > 0", c.RedisMaxDLQBytes)
	}
	if c.RedisDLQMaxEntries <= 0 {
		return fmt.Errorf("invalid REDIS_DLQ_MAX_ENTRIES / redis_dlq_max_entries %d: must be > 0", c.RedisDLQMaxEntries)
	}
	if c.RedisClaimMinIdle <= 0 {
		return fmt.Errorf("invalid REDIS_CLAIM_MIN_IDLE / redis_claim_min_idle %s: must be > 0", c.RedisClaimMinIdle)
	}
	if c.RedisPromoteInterval <= 0 {
		return fmt.Errorf("invalid REDIS_PROMOTE_INTERVAL / redis_promote_interval %s: must be > 0", c.RedisPromoteInterval)
	}
	if c.RedisPromoteBatchSize <= 0 {
		return fmt.Errorf("invalid REDIS_PROMOTE_BATCH_SIZE / redis_promote_batch_size %d: must be > 0", c.RedisPromoteBatchSize)
	}
	if c.RedisMaxDeliveries < 0 {
		return fmt.Errorf("invalid REDIS_MAX_DELIVERIES / redis_max_deliveries %d: must be >= 0", c.RedisMaxDeliveries)
	}
	if c.BufferType == "redis" {
		if c.RedisMaxBufferBytes < c.MaxMessageSize {
			return fmt.Errorf("invalid REDIS_MAX_BUFFER_BYTES (%d): must be >= MAX_MESSAGE_SIZE (%d)", c.RedisMaxBufferBytes, c.MaxMessageSize)
		}
		if c.RedisMaxScheduledBytes < c.MaxMessageSize {
			return fmt.Errorf("invalid REDIS_MAX_SCHEDULED_BYTES (%d): must be >= MAX_MESSAGE_SIZE (%d)", c.RedisMaxScheduledBytes, c.MaxMessageSize)
		}
		if c.RedisMaxDLQBytes < c.MaxMessageSize {
			return fmt.Errorf("invalid REDIS_MAX_DLQ_BYTES (%d): must be >= MAX_MESSAGE_SIZE (%d)", c.RedisMaxDLQBytes, c.MaxMessageSize)
		}
		minLease := 2 * c.SMTPTimeout
		if minLease < 60*time.Second {
			minLease = 60 * time.Second
		}
		if c.RedisClaimMinIdle < minLease {
			return fmt.Errorf("invalid REDIS_CLAIM_MIN_IDLE (%s): must be >= max(2*SMTP_TIMEOUT, 60s) (%s)", c.RedisClaimMinIdle, minLease)
		}
	}
	return nil
}

// FormatShellExports formats the resolved Config as POSIX-safe single-quoted shell export
// statements so container entrypoints and Go daemons share one unified configuration source.
func (c *Config) FormatShellExports() string {
	var b strings.Builder
	writeExport := func(key, val string) {
		b.WriteString("export ")
		b.WriteString(key)
		b.WriteByte('=')
		b.WriteString(shellQuote(val))
		b.WriteByte('\n')
	}

	writeExport("RELAY_DOMAIN", c.Domain)
	writeExport("RELAY_HOSTNAME", c.Hostname)
	writeExport("RELAY_PORT_HTTP", strconv.Itoa(c.PortHTTP))
	writeExport("RELAY_API_KEY", c.APIKey)
	writeExport("ALLOW_INSECURE_NO_AUTH", strconv.FormatBool(c.AllowInsecureNoAuth))
	writeExport("SMTP_USER", c.SMTPUser)
	writeExport("SMTP_PASS", c.SMTPPass)
	writeExport("SUBMISSION_HOST", c.SubmissionHost)
	// Only emit SUBMISSION_TLS_INSECURE when explicitly set, preserving automatic loopback
	// self-signed TLS tolerance when omitted.
	if c.SubmissionTLSInsecureSet {
		writeExport("SUBMISSION_TLS_INSECURE", strconv.FormatBool(c.SubmissionTLSInsecure))
	}
	writeExport("DISPATCHER_CONCURRENCY", strconv.Itoa(c.DispatcherConcurrency))
	writeExport("SMTP_TIMEOUT", c.SMTPTimeout.String())
	writeExport("OPENDKIM_ADDR", c.OpenDKIMAddr)
	writeExport("READYZ_CHECK_DAEMONS", strconv.FormatBool(c.ReadyzCheckDaemons))
	writeExport("DKIM_SELECTOR", c.DKIMSelector)
	writeExport("DKIM_KEY_PATH", c.DKIMKeyPath)
	writeExport("INBOUND_WEBHOOK_URL", c.InboundWebhookURL)
	writeExport("RELAY_INTEGRITY_SECRET", c.RelayIntegritySecret)
	writeExport("UPSTREAM_SMART_HOST", c.UpstreamSmartHost)
	writeExport("UPSTREAM_AUTH_USER", c.UpstreamAuthUser)
	writeExport("UPSTREAM_AUTH_PASS", c.UpstreamAuthPass)
	writeExport("TLS_CERT_PATH", c.TLSCertPath)
	writeExport("TLS_KEY_PATH", c.TLSKeyPath)
	writeExport("MAX_MESSAGE_SIZE", strconv.FormatInt(c.MaxMessageSize, 10))
	writeExport("BUFFER_TYPE", c.BufferType)
	writeExport("BUFFER_CAPACITY", strconv.Itoa(c.BufferCapacity))
	writeExport("SCHEDULED_CAPACITY", strconv.Itoa(c.ScheduledCapacity))
	writeExport("MAX_DELIVERY_ATTEMPTS", strconv.Itoa(c.MaxDeliveryAttempts))
	writeExport("MAX_SCHEDULE_HORIZON", c.MaxScheduleHorizon.String())
	writeExport("SPOOL_DIR", c.SpoolDir)
	writeExport("RELAY_SPOOL_DIR", c.SpoolDir)
	writeExport("REDIS_URL", c.RedisURL)
	writeExport("REDIS_STREAM", c.RedisStream)
	writeExport("REDIS_GROUP", c.RedisGroup)
	writeExport("REDIS_CLUSTER_MODE", strconv.FormatBool(c.RedisClusterMode))
	writeExport("REDIS_EXTERNAL_CONFIG_VERIFIED", strconv.FormatBool(c.RedisExternalConfigVerified))
	writeExport("REDIS_MAX_BUFFER_BYTES", strconv.FormatInt(c.RedisMaxBufferBytes, 10))
	writeExport("REDIS_MAX_SCHEDULED_BYTES", strconv.FormatInt(c.RedisMaxScheduledBytes, 10))
	writeExport("REDIS_MAX_DLQ_BYTES", strconv.FormatInt(c.RedisMaxDLQBytes, 10))
	writeExport("REDIS_DLQ_MAX_ENTRIES", strconv.Itoa(c.RedisDLQMaxEntries))
	writeExport("REDIS_CLAIM_MIN_IDLE", c.RedisClaimMinIdle.String())
	writeExport("REDIS_PROMOTE_INTERVAL", c.RedisPromoteInterval.String())
	writeExport("REDIS_PROMOTE_BATCH_SIZE", strconv.Itoa(c.RedisPromoteBatchSize))
	writeExport("REDIS_MAX_DELIVERIES", strconv.Itoa(c.RedisMaxDeliveries))
	writeExport("LOG_LEVEL", c.LogLevel)

	return b.String()
}

func shellQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

func parseEnvInt(name string, minVal, maxVal int) (int, bool, error) {
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return 0, false, nil
	}
	v, err := strconv.Atoi(raw)
	if err != nil {
		return 0, false, fmt.Errorf("invalid %s=%q: must be an integer", name, raw)
	}
	if v < minVal {
		return 0, false, fmt.Errorf("invalid %s=%q: must be >= %d", name, raw, minVal)
	}
	if maxVal > 0 && v > maxVal {
		return 0, false, fmt.Errorf("invalid %s=%q: must be <= %d", name, raw, maxVal)
	}
	return v, true, nil
}

func parseEnvInt64(name string, minVal int64) (int64, bool, error) {
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return 0, false, nil
	}
	v, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return 0, false, fmt.Errorf("invalid %s=%q: must be an integer", name, raw)
	}
	if v < minVal {
		return 0, false, fmt.Errorf("invalid %s=%q: must be >= %d", name, raw, minVal)
	}
	return v, true, nil
}

func parseEnvBool(name string) (bool, bool, error) {
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return false, false, nil
	}
	v, err := strconv.ParseBool(raw)
	if err != nil {
		return false, false, fmt.Errorf("invalid %s=%q: must be a boolean (true/false)", name, raw)
	}
	return v, true, nil
}

func parseEnvDuration(name string) (time.Duration, bool, error) {
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return 0, false, nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil {
		return 0, false, fmt.Errorf("invalid %s=%q: must be a valid Go duration (e.g. 30s, 5m, 720h)", name, raw)
	}
	if d <= 0 {
		return 0, false, fmt.Errorf("invalid %s=%q: duration must be > 0", name, raw)
	}
	return d, true, nil
}

func loadYAML(path string, cfg *Config) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	if err := yaml.Unmarshal(data, cfg); err != nil {
		return err
	}
	var presence struct {
		SubmissionTLSInsecure *bool `yaml:"submission_tls_insecure"`
	}
	if err := yaml.Unmarshal(data, &presence); err != nil {
		return err
	}
	if presence.SubmissionTLSInsecure != nil {
		cfg.SubmissionTLSInsecureSet = true
	}
	return nil
}

func generateRandomHex(bytesCount int) string {
	b := make([]byte, bytesCount)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func validateRedisStreamNamespace(ns string) error {
	trimmed := strings.TrimSpace(ns)
	if trimmed == "" {
		return fmt.Errorf("invalid REDIS_STREAM / redis_stream: must not be empty")
	}
	if strings.ContainsAny(trimmed, " \t\r\n\x00") {
		return fmt.Errorf("invalid REDIS_STREAM / redis_stream %q: must not contain whitespace or control characters", ns)
	}
	openIdx := strings.IndexByte(trimmed, '{')
	closeIdx := strings.IndexByte(trimmed, '}')
	if openIdx == -1 && closeIdx == -1 {
		return nil
	}
	if openIdx == -1 || closeIdx == -1 || closeIdx <= openIdx+1 {
		return fmt.Errorf("invalid REDIS_STREAM / redis_stream %q: hash tag braces must contain a non-empty tag like {drop_relay_spool}", ns)
	}
	if strings.IndexByte(trimmed[openIdx+1:], '{') != -1 || strings.IndexByte(trimmed[closeIdx+1:], '}') != -1 {
		return fmt.Errorf("invalid REDIS_STREAM / redis_stream %q: must contain at most one hash tag pair", ns)
	}
	return nil
}

func isUnsupportedRedisSentinelURL(raw string) bool {
	lower := strings.ToLower(strings.TrimSpace(raw))
	if lower == "" {
		return false
	}
	for _, part := range strings.Split(lower, ",") {
		p := strings.TrimSpace(part)
		if strings.HasPrefix(p, "redis-sentinel://") || strings.HasPrefix(p, "rediss-sentinel://") {
			return true
		}
		if strings.Contains(p, "master_name=") || strings.Contains(p, "sentinel=") {
			return true
		}
	}
	return false
}
