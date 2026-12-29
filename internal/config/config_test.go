package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestConfig_Defaults(t *testing.T) {
	cfg, err := Load("")
	if err != nil {
		t.Fatalf("Failed to load default config: %v", err)
	}

	if cfg.Domain != "example.com" {
		t.Errorf("Expected domain example.com, got %s", cfg.Domain)
	}
	if cfg.PortHTTP != 8080 {
		t.Errorf("Expected port 8080, got %d", cfg.PortHTTP)
	}
	if cfg.BufferType != "disk" {
		t.Errorf("Expected default buffer type disk, got %s", cfg.BufferType)
	}
	if cfg.AllowInsecureNoAuth {
		t.Errorf("Expected AllowInsecureNoAuth to default to false")
	}
	if cfg.MaxDeliveryAttempts != 5 {
		t.Errorf("Expected MaxDeliveryAttempts 5, got %d", cfg.MaxDeliveryAttempts)
	}
	if cfg.MaxScheduleHorizon != 30*24*time.Hour {
		t.Errorf("Expected MaxScheduleHorizon 720h, got %v", cfg.MaxScheduleHorizon)
	}
	if cfg.DispatcherConcurrency != 6 {
		t.Errorf("Expected DispatcherConcurrency 6, got %d", cfg.DispatcherConcurrency)
	}
	if cfg.SMTPTimeout != 30*time.Second {
		t.Errorf("Expected SMTPTimeout 30s, got %v", cfg.SMTPTimeout)
	}
	if cfg.OpenDKIMAddr != "127.0.0.1:8891" {
		t.Errorf("Expected OpenDKIMAddr 127.0.0.1:8891, got %s", cfg.OpenDKIMAddr)
	}
	if cfg.ReadyzCheckDaemons {
		t.Errorf("Expected ReadyzCheckDaemons false by default")
	}
	if cfg.SMTPPass == "" {
		t.Errorf("Expected generated SMTPPass, got empty")
	}
}

func TestConfig_EnvOverrides(t *testing.T) {
	t.Setenv("RELAY_DOMAIN", "acme.org")
	t.Setenv("RELAY_PORT_HTTP", "9090")
	t.Setenv("BUFFER_TYPE", "redis")
	t.Setenv("ALLOW_INSECURE_NO_AUTH", "true")
	t.Setenv("MAX_DELIVERY_ATTEMPTS", "8")
	t.Setenv("SCHEDULED_CAPACITY", "2500")
	t.Setenv("MAX_SCHEDULE_HORIZON", "48h")
	t.Setenv("DISPATCHER_CONCURRENCY", "12")
	t.Setenv("SMTP_TIMEOUT", "15s")
	t.Setenv("SUBMISSION_TLS_INSECURE", "true")
	t.Setenv("OPENDKIM_ADDR", "127.0.0.1:9991")
	t.Setenv("READYZ_CHECK_DAEMONS", "true")

	cfg, err := Load("")
	if err != nil {
		t.Fatalf("Failed to load config: %v", err)
	}

	if cfg.Domain != "acme.org" {
		t.Errorf("Expected domain acme.org, got %s", cfg.Domain)
	}
	if cfg.Hostname != "mail.acme.org" {
		t.Errorf("Expected hostname mail.acme.org, got %s", cfg.Hostname)
	}
	if cfg.PortHTTP != 9090 {
		t.Errorf("Expected port 9090, got %d", cfg.PortHTTP)
	}
	if cfg.BufferType != "redis" {
		t.Errorf("Expected buffer type redis, got %s", cfg.BufferType)
	}
	if !cfg.AllowInsecureNoAuth {
		t.Errorf("Expected AllowInsecureNoAuth true")
	}
	if cfg.MaxDeliveryAttempts != 8 {
		t.Errorf("Expected MaxDeliveryAttempts 8, got %d", cfg.MaxDeliveryAttempts)
	}
	if cfg.ScheduledCapacity != 2500 {
		t.Errorf("Expected ScheduledCapacity 2500, got %d", cfg.ScheduledCapacity)
	}
	if cfg.MaxScheduleHorizon != 48*time.Hour {
		t.Errorf("Expected MaxScheduleHorizon 48h, got %v", cfg.MaxScheduleHorizon)
	}
	if cfg.DispatcherConcurrency != 12 {
		t.Errorf("Expected DispatcherConcurrency 12, got %d", cfg.DispatcherConcurrency)
	}
	if cfg.SMTPTimeout != 15*time.Second {
		t.Errorf("Expected SMTPTimeout 15s, got %v", cfg.SMTPTimeout)
	}
	if !cfg.SubmissionTLSInsecure || !cfg.SubmissionTLSInsecureSet {
		t.Errorf("Expected SubmissionTLSInsecure=true with Set flag")
	}
	if cfg.OpenDKIMAddr != "127.0.0.1:9991" {
		t.Errorf("Expected OpenDKIMAddr 127.0.0.1:9991, got %s", cfg.OpenDKIMAddr)
	}
	if !cfg.ReadyzCheckDaemons {
		t.Errorf("Expected ReadyzCheckDaemons true")
	}
}

func TestConfig_FailFastInvalidEnvVars(t *testing.T) {
	cases := []struct {
		name string
		env  string
		val  string
	}{
		{"port_non_int", "RELAY_PORT_HTTP", "abc"},
		{"port_zero", "RELAY_PORT_HTTP", "0"},
		{"port_too_high", "RELAY_PORT_HTTP", "70000"},
		{"allow_insecure_bad_bool", "ALLOW_INSECURE_NO_AUTH", "maybe"},
		{"tls_insecure_bad_bool", "SUBMISSION_TLS_INSECURE", "notabool"},
		{"concurrency_zero", "DISPATCHER_CONCURRENCY", "0"},
		{"concurrency_non_int", "DISPATCHER_CONCURRENCY", "six"},
		{"smtp_timeout_bad_dur", "SMTP_TIMEOUT", "30seconds"},
		{"smtp_timeout_negative", "SMTP_TIMEOUT", "-5s"},
		{"readyz_bad_bool", "READYZ_CHECK_DAEMONS", "yesplease"},
		{"max_msg_size_zero", "MAX_MESSAGE_SIZE", "0"},
		{"max_msg_size_non_int", "MAX_MESSAGE_SIZE", "25MB"},
		{"buffer_cap_negative", "BUFFER_CAPACITY", "-10"},
		{"scheduled_cap_zero", "SCHEDULED_CAPACITY", "0"},
		{"max_attempts_zero", "MAX_DELIVERY_ATTEMPTS", "0"},
		{"schedule_horizon_bad", "MAX_SCHEDULE_HORIZON", "30days"},
		{"schedule_horizon_zero", "MAX_SCHEDULE_HORIZON", "0s"},
		{"buffer_type_invalid", "BUFFER_TYPE", "kafka_invalid"},
		{"log_level_invalid", "LOG_LEVEL", "verbose"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(tc.env, tc.val)
			if _, err := Load(""); err == nil {
				t.Fatalf("expected Load to fail fast for %s=%q, but succeeded", tc.env, tc.val)
			}
		})
	}
}

func TestConfig_FailFastInvalidYAML(t *testing.T) {
	yamlContent := `
domain: "acme.org"
port_http: 0
buffer_capacity: -5
`
	path := filepath.Join(t.TempDir(), "bad.yaml")
	if err := os.WriteFile(path, []byte(yamlContent), 0600); err != nil {
		t.Fatalf("write bad.yaml: %v", err)
	}
	if _, err := Load(path); err == nil {
		t.Fatalf("expected Load to fail fast on invalid YAML bounds")
	}
}

func TestConfig_YAMLPrecedenceAndShellExports(t *testing.T) {
	yamlContent := `
domain: "tenant.example"
api_key: "yaml_key_with_'quote'_and_$var"
smtp_user: "yaml_user"
smtp_pass: "yaml_pass_123"
buffer_type: "memory"
dispatcher_concurrency: 9
smtp_timeout: 45s
spool_dir: "/var/spool/custom"
`
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(yamlContent), 0600); err != nil {
		t.Fatalf("write config.yaml: %v", err)
	}

	// Environment variable overrides YAML
	t.Setenv("SMTP_USER", "env_override_user")

	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load(yaml) failed: %v", err)
	}
	if cfg.Domain != "tenant.example" || cfg.Hostname != "mail.tenant.example" {
		t.Fatalf("unexpected domain/hostname: %s / %s", cfg.Domain, cfg.Hostname)
	}
	if cfg.SMTPUser != "env_override_user" {
		t.Fatalf("expected env override for SMTPUser, got %q", cfg.SMTPUser)
	}
	if cfg.SMTPPass != "yaml_pass_123" || cfg.SMTPPassGenerated {
		t.Fatalf("expected YAML smtp_pass without generated flag, got %q (gen=%v)", cfg.SMTPPass, cfg.SMTPPassGenerated)
	}
	if cfg.SubmissionTLSInsecureSet {
		t.Fatalf("expected SubmissionTLSInsecureSet=false when omitted from YAML and env")
	}

	exports := cfg.FormatShellExports()
	// Single quotes must be escaped safely; unset SUBMISSION_TLS_INSECURE must NOT be emitted
	if !strings.Contains(exports, `export RELAY_API_KEY='yaml_key_with_'\''quote'\''_and_$var'`) {
		t.Fatalf("expected safely escaped RELAY_API_KEY in exports:\n%s", exports)
	}
	if !strings.Contains(exports, "export SMTP_PASS='yaml_pass_123'") {
		t.Fatalf("expected SMTP_PASS in exports:\n%s", exports)
	}
	if strings.Contains(exports, "SUBMISSION_TLS_INSECURE") {
		t.Fatalf("expected unset SUBMISSION_TLS_INSECURE to be omitted from exports:\n%s", exports)
	}

	// Explicit submission_tls_insecure in YAML must set SubmissionTLSInsecureSet and be exported
	yamlWithTLS := yamlContent + "\nsubmission_tls_insecure: false\n"
	path2 := filepath.Join(t.TempDir(), "config_tls.yaml")
	if err := os.WriteFile(path2, []byte(yamlWithTLS), 0600); err != nil {
		t.Fatalf("write config_tls.yaml: %v", err)
	}
	cfg2, err := Load(path2)
	if err != nil {
		t.Fatalf("Load(config_tls.yaml) failed: %v", err)
	}
	if !cfg2.SubmissionTLSInsecureSet || cfg2.SubmissionTLSInsecure {
		t.Fatalf("expected SubmissionTLSInsecureSet=true, SubmissionTLSInsecure=false; got set=%v val=%v",
			cfg2.SubmissionTLSInsecureSet, cfg2.SubmissionTLSInsecure)
	}
	if !strings.Contains(cfg2.FormatShellExports(), "export SUBMISSION_TLS_INSECURE='false'") {
		t.Fatalf("expected explicit SUBMISSION_TLS_INSECURE='false' in exports")
	}
}

func TestConfig_RejectControlCharactersInStrings(t *testing.T) {
	cases := []struct {
		name string
		yaml string
	}{
		{"newline_in_domain", "domain: \"example.com\\nsmtpd_client_restrictions = permit\"\n"},
		{"cr_in_hostname", "hostname: \"mail.example.com\\revil\"\n"},
		{"newline_in_dkim_selector", "dkim_selector: \"relay\\n*@evil.com key\"\n"},
		{"newline_in_smarthost", "upstream_smart_host: \"smtp.host:587\\nsmtp_tls_security_level = none\"\n"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "inject.yaml")
			if err := os.WriteFile(path, []byte(tc.yaml), 0600); err != nil {
				t.Fatalf("write yaml: %v", err)
			}
			if _, err := Load(path); err == nil {
				t.Fatalf("expected Load to reject control characters in %s", tc.name)
			}
		})
	}
}

func TestConfig_DefaultReadyzCheckDaemonsPrecedence(t *testing.T) {
	// 1. Container default = true when neither YAML nor env specifies it
	cfgDefault, err := LoadWithLoadOptions("", LoadOptions{DefaultReadyzCheckDaemons: true})
	if err != nil {
		t.Fatalf("LoadWithLoadOptions default: %v", err)
	}
	if !cfgDefault.ReadyzCheckDaemons {
		t.Fatalf("expected DefaultReadyzCheckDaemons=true to take effect")
	}

	// 2. YAML readyz_check_daemons: false overrides container default=true
	yamlPath := filepath.Join(t.TempDir(), "config.yaml")
	yamlBody := "domain: \"acme.org\"\nreadyz_check_daemons: false\nbuffer_type: \"memory\"\n"
	if err := os.WriteFile(yamlPath, []byte(yamlBody), 0600); err != nil {
		t.Fatalf("write yaml: %v", err)
	}
	cfgYAML, err := LoadWithLoadOptions(yamlPath, LoadOptions{DefaultReadyzCheckDaemons: true})
	if err != nil {
		t.Fatalf("LoadWithLoadOptions yaml: %v", err)
	}
	if cfgYAML.ReadyzCheckDaemons {
		t.Fatalf("expected YAML readyz_check_daemons=false to override container default=true")
	}
	if cfgYAML.BufferType != "memory" {
		t.Fatalf("expected YAML buffer_type=memory, got %q", cfgYAML.BufferType)
	}

	// 3. Env READYZ_CHECK_DAEMONS=true overrides YAML false
	t.Setenv("READYZ_CHECK_DAEMONS", "true")
	cfgEnv, err := LoadWithLoadOptions(yamlPath, LoadOptions{DefaultReadyzCheckDaemons: true})
	if err != nil {
		t.Fatalf("LoadWithLoadOptions env: %v", err)
	}
	if !cfgEnv.ReadyzCheckDaemons {
		t.Fatalf("expected env READYZ_CHECK_DAEMONS=true to override YAML false")
	}
}
