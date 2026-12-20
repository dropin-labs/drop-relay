package config

import (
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
