package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/dropin-labs/drop-relay/internal/buffer"
	"github.com/dropin-labs/drop-relay/internal/config"
	"github.com/dropin-labs/drop-relay/internal/crypto"
	"github.com/dropin-labs/drop-relay/internal/dispatcher"
	relayHTTP "github.com/dropin-labs/drop-relay/internal/http"
)

var Version = "0.2.2"

func main() {
	if len(os.Args) > 1 {
		switch os.Args[1] {
		case "generate-dkim":
			runGenerateDKIM(os.Args[2:])
			return
		case "export-env":
			runExportEnv(os.Args[2:])
			return
		case "version", "--version", "-v":
			fmt.Printf("drop-relay v%s\n", Version)
			return
		}
	}

	runServer()
}

func runServer() {
	configPath := flag.String("config", "", "Path to YAML configuration file")
	noConfigFile := flag.Bool("no-config-file", false, "Skip auto-discovering default config/config.yaml")
	flag.Parse()

	cfg, err := config.LoadWithOptions(*configPath, *noConfigFile)
	if err != nil {
		log.Fatalf("[FATAL] Configuration load failed: %v", err)
	}

	// Fail-closed API authentication enforcement (Issue 3)
	if cfg.APIKey == "" {
		if !cfg.AllowInsecureNoAuth {
			log.Fatalf("[FATAL] RELAY_API_KEY is required (fail-closed). Set RELAY_API_KEY or explicitly set ALLOW_INSECURE_NO_AUTH=true for local development.")
		}
		log.Printf("[WARN] SECURITY WARNING: RELAY_API_KEY is unset and ALLOW_INSECURE_NO_AUTH=true; POST /v1/send is running WITHOUT authentication!")
	}

	log.Printf("[INFO] Initializing drop-relay v%s (domain=%s, hostname=%s, buffer=%s, workers=%d)",
		Version, cfg.Domain, cfg.Hostname, cfg.BufferType, cfg.DispatcherConcurrency)

	if cfg.BufferType == "redis" {
		log.Printf("[WARN] BUFFER_TYPE=redis currently has known production limitations (stream ID acking, retry/DLQ, PEL recovery — tracked in the open RedisBuffer rewrite issue). Use BUFFER_TYPE=disk for production durability until resolved.")
	}

	// Initialize Buffer Engine
	buf, err := buffer.NewBuffer(cfg)
	if err != nil {
		log.Fatalf("[FATAL] Failed to initialize buffer engine: %v", err)
	}
	defer buf.Close()

	// Initialize and Start Dispatcher Worker Pool
	disp := dispatcher.NewDispatcher(cfg, buf, cfg.DispatcherConcurrency)
	disp.Start()
	log.Printf("[INFO] Delivery dispatcher pool started (target=%s, workers=%d)", cfg.SubmissionHost, cfg.DispatcherConcurrency)

	// Initialize HTTP Server
	srv := relayHTTP.NewServer(cfg, buf)

	// Graceful shutdown handling
	stopCh := make(chan os.Signal, 1)
	signal.Notify(stopCh, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		log.Printf("[INFO] Ingestion API listening on :%d", cfg.PortHTTP)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("[FATAL] HTTP server error: %v", err)
		}
	}()

	sig := <-stopCh
	log.Printf("[INFO] Received signal %v. Initiating graceful shutdown...", sig)

	// 1. Gracefully drain HTTP ingress (marks /readyz draining and finishes in-flight requests)
	ctxShut, cancelShut := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelShut()
	if err := srv.Shutdown(ctxShut); err != nil {
		log.Printf("[WARN] HTTP server graceful shutdown completed with error: %v", err)
	}

	// 2. Drain active dispatcher workers within container stop_grace_period budget
	if cfg.BufferType == "memory" {
		// Close memory buffer first so workers drain remaining queued items before exiting
		log.Printf("[INFO] Draining in-memory spool buffer (grace period: 15s)...")
		_ = buf.Close()
		if !disp.Wait(15 * time.Second) {
			disp.Stop(2 * time.Second)
		}
	} else {
		log.Printf("[INFO] Draining active delivery workers (grace period: 15s)...")
		disp.Stop(15 * time.Second)
		_ = buf.Close()
	}

	log.Printf("[INFO] drop-relay shutdown complete.")
}

func runExportEnv(args []string) {
	fs := flag.NewFlagSet("export-env", flag.ExitOnError)
	configPath := fs.String("config", "", "Path to YAML configuration file")
	defaultReadyz := fs.Bool("default-readyz-check-daemons", false, "Default readyz_check_daemons to true before applying YAML and environment overrides")
	_ = fs.Parse(args)

	cfg, err := config.LoadWithLoadOptions(*configPath, config.LoadOptions{
		DefaultReadyzCheckDaemons: *defaultReadyz,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "[FATAL] Configuration validation failed: %v\n", err)
		os.Exit(1)
	}
	if cfg.SMTPPassGenerated {
		fmt.Fprintln(os.Stderr, "[INFO] Generated ephemeral submission password (redacted from logs).")
	}
	fmt.Print(cfg.FormatShellExports())
}

func runGenerateDKIM(args []string) {
	fs := flag.NewFlagSet("generate-dkim", flag.ExitOnError)
	selector := fs.String("selector", "relay", "DKIM DNS selector")
	domain := fs.String("domain", "example.com", "Signing domain")
	keyPath := fs.String("out", "/etc/opendkim/keys/relay.private", "Path to save private key")
	force := fs.Bool("force", false, "Overwrite existing private key file")
	_ = fs.Parse(args)

	// Override from env if present
	if envDom := os.Getenv("RELAY_DOMAIN"); envDom != "" && *domain == "example.com" {
		*domain = envDom
	}
	if envSel := os.Getenv("DKIM_SELECTOR"); envSel != "" && *selector == "relay" {
		*selector = envSel
	}
	if envOut := os.Getenv("DKIM_KEY_PATH"); envOut != "" && *keyPath == "/etc/opendkim/keys/relay.private" {
		*keyPath = envOut
	}

	pubB64, dnsRecord, err := crypto.GenerateDKIMKeyPairWithOptions(*keyPath, *selector, *domain, *force)
	if err != nil {
		log.Fatalf("DKIM generation failed: %v", err)
	}

	chunkedRecord := crypto.FormatChunkedTXT(dnsRecord)

	fmt.Printf("\n=== DKIM Key Generation Successful ===\n")
	fmt.Printf("Private Key Path: %s\n", *keyPath)
	fmt.Printf("Selector:         %s\n", *selector)
	fmt.Printf("Domain:           %s\n\n", *domain)
	fmt.Printf("--- DNS TXT Record (Publish at %s._domainkey.%s) ---\n", *selector, *domain)
	fmt.Printf("Host/Name: %s._domainkey\n", *selector)
	fmt.Printf("Type:      TXT\n")
	fmt.Printf("Value (Single Line):\n  %s\n\n", dnsRecord)
	fmt.Printf("Value (RFC 4408 Split/Chunked Format for BIND/Cloudflare):\n  %s\n\n", chunkedRecord)
	fmt.Printf("Raw Base64 Public Key: %s\n\n", pubB64)
}
