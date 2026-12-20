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
}
