# drop-relay

[![CI/CD Pipeline](https://github.com/dropin-labs/drop-relay/actions/workflows/ci.yml/badge.svg)](https://github.com/dropin-labs/drop-relay/actions/workflows/ci.yml)
[![GitHub Release](https://img.shields.io/github/v/release/dropin-labs/drop-relay?color=22c55e)](https://github.com/dropin-labs/drop-relay/releases)
[![Container Image](https://img.shields.io/badge/ghcr.io-dropin--labs%2Fdrop--relay-blue?logo=docker)](https://github.com/dropin-labs/drop-relay/pkgs/container/drop-relay)
[![Container Size](https://img.shields.io/badge/container%20size-32MB-informational)](docker/Dockerfile)
[![Trivy Security](https://img.shields.io/badge/trivy%20audit-0%20CVEs-brightgreen)](SECURITY.md)
[![License](https://img.shields.io/badge/license-Apache_2.0-blue.svg)](LICENSE)

> High-throughput, self-contained mail transfer agent (MTA), automated DKIM signing engine, and bidirectional delivery proxy for modern container architectures.

`drop-relay` extracts and generalizes production email delivery into an unopinionated, zero-bloat systems utility. It provides a dual-interface architecture: a modern high-throughput HTTP ingestion API (`POST /v1/send`) alongside a standard RFC 5322/6409 SMTP submission daemon (`:587`), backed by pluggable bounded spool buffers and an inbound webhook pipe bridge (`:25`).

---

## Architecture at a Glance

```
                ┌──────────────────────────────────────────────────────────────────────┐
                │                             drop-relay                               │
                │                                                                      │
HTTP /v1/send ─►│ [Ingest API] ──► [Disk Spool] ──► [Pooled SMTP] ──► [subcleanup]     │
                │  (Fail-Closed)    (Constant-RAM)   (:587 + TLS)      (REPLACE Rcvd)  │
SMTP (:587) ───►│ [Submission] ───────────────────────────────────────►   │            │
                │                                                         ▼            │
                │                                                   [OpenDKIM :8891]   │
                │                                                   (tempfail on :587) │
                │                                                         │            │
                │                                                         ▼            │
                │                                                   [Postfix qmgr] ────┼─► Remote MX / Smart-Host
Inbound MX ────►│ [Postfix :25] ──► [OpenDKIM Verify] ──► [relay-ingest HMAC Bridge] ──┼─► HTTP Inbound Webhook
                └──────────────────────────────────────────────────────────────────────┘
```

For complete technical specifications, retry backoff equations, and kernel socket topologies, read the **[Architecture Specification](ARCHITECTURE.md)**. For version history and upgrade notes, see **[CHANGELOG.md](CHANGELOG.md)**.

---

## Key Features

* **Dual Ingestion Engine**: Accept mail via fail-closed JSON REST API (`POST /v1/send` with strict RFC 5321/5322 validation, CWE-93 CRLF protection, and Quoted-Printable `413` size guard) or standard RFC 6409 SMTP submission (`:587`) with mandatory STARTTLS and Cyrus SASL authentication.
* **Constant-RAM Crash-Durable Spool**: Default directory-indexed `disk` spool (`spool/{ready,scheduled,dead-letter,corrupt,tmp}`) with lazy body reads, single min-heap scheduler, atomic `fsync` + rename persistence, separate ready/scheduled backpressure quotas (`503 Service Unavailable`), capped backoff, and dead-letter quarantine. Also supports bounded `memory` mode (and experimental `redis` mode pending [#3](https://github.com/dropin-labs/drop-relay/issues/3)).
* **Pooled SMTP Dispatch & Silent Supervision**: Per-worker reusable STARTTLS+SASL sessions with strict socket deadlines, proactive `30s` idle `QUIT` reaping (releasing Postfix `smtpd` slots with zero idle timers), `4xx`/`5xx` error classification, graceful drain without aborting in-flight `DATA`, and zero-fork `/proc/<pid>/status` 3-daemon supervision (`relay`, `postfix`, `opendkim`) with zero syslog flooding.
* **Inbound Webhook Pipe Bridge**: Listens on Port 25, verifies inbound DKIM untouched, captures raw `.eml` envelopes safely via `relay-ingest` (`mail-ingest.sh`), signs payloads with HMAC-SHA256 (`X-Relay-Signature`), and dispatches to HTTP webhooks with POSIX `<sysexits.h>` exit code mapping (`0` OK, `67` Hard Bounce, `75` Deferral).
* **Automated Cryptography**: Automatic 2048-bit RSA DKIM keygen (`relay generate-dkim`), fail-closed signing on `:587` (`tempfail`), loopback-only `TrustedHosts`, unambiguous multi-tenant key discovery (`<selector>._domainkey.<domain>.private`, `<domain>--<selector>.private`, `<domain>.private`, `<selector>.private`), and RFC 4408 chunked DNS TXT formatting.
* **Submission-Only Header Hygiene**: Dedicated `subcleanup` PCRE filter on `:587` sanitizes internal RFC 1918/loopback `Received` hops via `REPLACE` and strips client `User-Agent`/`X-Mailer` fingerprints without mutating inbound Port 25 mail.
* **Deliverability Doctor**: Built-in CLI diagnostic tool (`verify-dns.sh`) auditing MX, SPF, HELO SPF, DKIM, DMARC, and FCrDNS PTR records via Google DNS-over-HTTPS (`dns.google`).
* **Zero-CVE Security Footprint**: Hardened Alpine 3.22 runtime (`apk upgrade --no-cache`) with `cap_drop: [ALL]`, `no-new-privileges:true`, non-root `relay` daemon (`UID 10001`), and `PLAIN`/`LOGIN`-only SASL over mandatory STARTTLS, continuously audited via Aqua Security Trivy.
* **Native Telemetry**: Self-updating Prometheus metrics exporter (`/metrics` with `GaugeFunc` `relay_queue_depth`, `relay_queue_ready`, `relay_queue_scheduled`, plus `relay_messages_dead_lettered_total`), structured error logs, `/healthz`, and daemon-aware `/readyz` probes (buffer + Postfix `:587` + OpenDKIM `:8891`).

---

## Quickstart

### Container Images & Release Packages
Multi-arch (`linux/amd64`, `linux/arm64`) container images are published on GitHub Container Registry:
```bash
# Immutable patch pin (recommended for production)
docker pull ghcr.io/dropin-labs/drop-relay:0.2.2

# Rolling minor tag (automatically tracks 0.2.x patch releases)
docker pull ghcr.io/dropin-labs/drop-relay:0.2

# Latest stable release
docker pull ghcr.io/dropin-labs/drop-relay:latest
```

Pre-built static CLI binaries (`relay`, `relay generate-dkim`, `relay export-env`, `relay version`) for `linux/amd64`, `linux/arm64`, `darwin/amd64`, and `darwin/arm64` plus `SHA256SUMS.txt` are published on every [GitHub Release](https://github.com/dropin-labs/drop-relay/releases):
```bash
curl -fsSLO https://github.com/dropin-labs/drop-relay/releases/latest/download/drop-relay_0.2.2_linux_amd64.tar.gz
curl -fsSLO https://github.com/dropin-labs/drop-relay/releases/latest/download/SHA256SUMS.txt
grep linux_amd64 SHA256SUMS.txt | sha256sum -c -
```

### 1. Initialize Environment & Keys
```bash
# Clone repository
git clone https://github.com/dropin-labs/drop-relay.git
cd drop-relay

# Configure environment
cp .env.example .env

# Generate 2048-bit RSA DKIM keypair and DNS TXT record
make dkim
# (Or using container: docker run --rm -v $(pwd)/keys:/etc/opendkim/keys ghcr.io/dropin-labs/drop-relay:latest generate-dkim -domain example.com)
```

### 2. Verify Deliverability DNS
Audit and verify public DNS records via DNS-over-HTTPS before sending:
```bash
./scripts/verify-dns.sh --domain example.com --hostname mail.example.com
```

### 3. Boot Container Stack
```bash
docker compose up -d
```

The relay is now listening on:
* **`http://127.0.0.1:8080`**: Ingestion REST API, `/healthz`, `/readyz`, and `/metrics` (loopback-bound by default)
* **`127.0.0.1:587`**: SMTP Submission (STARTTLS + Cyrus SASL; set `BIND_SUBMISSION=0.0.0.0` only if external hosts submit on `:587`)
* **`0.0.0.0:25`**: Inbound MX Listener (when public port 25 is mapped)

---

## Dispatch Examples

### HTTP REST API (`POST /v1/send`)
```bash
curl -X POST http://localhost:8080/v1/send \
  -H "Authorization: Bearer ${RELAY_API_KEY}" \
  -H "Content-Type: application/json" \
  -d '{
    "from": "ops@example.com",
    "from_name": "Cloud Operations",
    "to": "devops@target.com",
    "subject": "Infrastructure Provisioned",
    "text": "All services operating normally.",
    "html": "<p>All services operating <strong>normally</strong>.</p>",
    "headers": {
      "X-Entity-ID": "tenant_1234"
    }
  }'
```

#### Scheduled & Delayed Dispatch
Schedule emails for deferred delivery using either a relative duration string (`delay`) or a future ISO 8601 / RFC 3339 timestamp (`send_at`):
```bash
# Relative delay (e.g., 30s, 15m, 2h)
curl -X POST http://localhost:8080/v1/send \
  -H "Authorization: Bearer ${RELAY_API_KEY}" \
  -H "Content-Type: application/json" \
  -d '{
    "from": "ops@example.com",
    "to": "user@target.com",
    "subject": "Follow-up Reminder",
    "text": "Checking in after 1 hour.",
    "delay": "1h"
  }'

# Absolute RFC 3339 timestamp
curl -X POST http://localhost:8080/v1/send \
  -H "Authorization: Bearer ${RELAY_API_KEY}" \
  -H "Content-Type: application/json" \
  -d '{
    "from": "ops@example.com",
    "to": "user@target.com",
    "subject": "Product Launch Announcement",
    "text": "We are officially live!",
    "send_at": "2026-10-28T09:00:00Z"
  }'
```

### SMTP Submission (Node.js / Python / Go)
```javascript
const nodemailer = require("nodemailer");

const transporter = nodemailer.createTransport({
  host: "127.0.0.1",
  port: 587,
  secure: false, // Upgrades via mandatory STARTTLS
  requireTLS: true,
  auth: {
    user: process.env.SMTP_USER,
    pass: process.env.SMTP_PASS,
  },
});

await transporter.sendMail({
  from: '"Operations" <ops@example.com>',
  to: "recipient@domain.com",
  subject: "System Heartbeat",
  text: "drop-relay submission verified.",
});
```

---

## Inbound Webhook Pipe Bridge

When `INBOUND_WEBHOOK_URL` is configured, inbound mail delivered to Port 25 is piped to your application webhook:

```
[Inbound Email :25] ──► [mail-ingest.sh] ──(HMAC-SHA256)──► POST https://api.yourdomain.com/webhooks/mail
```

### Webhook Headers
| Header | Description | Example |
|:---|:---|:---|
| `Content-Type` | Raw MIME envelope | `message/rfc822` |
| `X-Relay-Signature` | HMAC-SHA256 of raw `.eml` body | `77522fbd377b0f...` |
| `X-Relay-Sender` | Envelope sender (`RFC 5321 MAIL FROM`) | `sender@external.com` |
| `X-Relay-Recipient` | Envelope recipient (`RFC 5321 RCPT TO`) | `inbox@example.com` |

### HTTP Status Code Mapping
* **`200..204`**: Successfully accepted (`EX_OK` = 0). Postfix deletes the spool message.
* **`404`**: User does not exist (`EX_NOUSER` = 67). Postfix emits an RFC 550 hard bounce.
* **`500` / Timeout**: Webhook unavailable (`EX_TEMPFAIL` = 75). Postfix retains the message and retries using exponential backoff.

---

## Configuration Matrix

| Environment Variable | Default | Required | Description |
|:---|:---|:---:|:---|
| `RELAY_DOMAIN` | `example.com` | **Yes** | Primary sending domain |
| `RELAY_HOSTNAME` | `mail.example.com` | **Yes** | FQDN for HELO/EHLO and MX identification |
| `RELAY_PORT_HTTP` | `8080` | No | HTTP Ingestion API listening port (unprivileged `>= 1024` as non-root `relay`; also honored by Docker `HEALTHCHECK`) |
| `RELAY_CONFIG` | _(auto-detect)_ | No | Optional path to unified YAML config file hydrated via `relay export-env` (auto-checks `/etc/drop-relay/config.yaml`; env/secrets override YAML) |
| `RELAY_API_KEY` | _(empty)_ | **Yes** | Fail-closed Bearer token for `POST /v1/send` (refuses startup if unset unless `ALLOW_INSECURE_NO_AUTH=true`) |
| `ALLOW_INSECURE_NO_AUTH` | `false` | No | Explicit opt-in to disable Bearer auth on `/v1/send` for local development only |
| `SMTP_USER` | `relay_user` | **Yes** | Cyrus SASL submission username (port 587) |
| `SMTP_PASS` | _(generated)_ | **Yes** | Cyrus SASL submission password (redacted from container logs) |
| `BIND_SUBMISSION` | `127.0.0.1` | No | Host bind IP for Port 587 in Compose (`0.0.0.0` only if external hosts submit on `:587`) |
| `DKIM_SELECTOR` | `relay` | No | Default DKIM DNS selector (published at `<selector>._domainkey`) |
| `DKIM_KEY_PATH` | `/etc/opendkim/keys/relay.private` | No | Default file path for `relay generate-dkim` |
| `OPENDKIM_EXTRA_TRUSTED_HOSTS` | _(empty)_ | No | Optional comma/space-separated extra hosts/CIDRs added to loopback-only OpenDKIM `TrustedHosts` |
| `BUFFER_TYPE` | `disk` | No | Spool backend: `disk` (default, constant-RAM crash-durable), `memory`, or `redis` _(experimental — see [#3](https://github.com/dropin-labs/drop-relay/issues/3))_ |
| `RELAY_SPOOL_DIR` / `SPOOL_DIR` | `/var/spool/drop-relay` | No | Spool directory path when `BUFFER_TYPE=disk` (`RELAY_SPOOL_DIR` takes precedence) |
| `BUFFER_CAPACITY` | `10000` | No | Maximum bounded ready-queue capacity |
| `SCHEDULED_CAPACITY` | `10000` | No | Separate bounded capacity for future-scheduled messages |
| `MAX_DELIVERY_ATTEMPTS` | `5` | No | Max delivery retries before moving messages to `spool/dead-letter/` |
| `MAX_SCHEDULE_HORIZON` | `720h` (`30d`) | No | Maximum allowed `delay` / future `send_at` scheduling horizon |
| `DISPATCHER_CONCURRENCY` | `6` | No | Number of concurrent persistent SMTP dispatch workers |
| `SMTP_TIMEOUT` | `30s` | No | Per-transaction SMTP socket read/write deadline |
| `SUBMISSION_TLS_INSECURE` | _(auto)_ | No | Skip TLS cert verification on `SUBMISSION_HOST` (auto `true` on loopback, `false` on remote hosts) |
| `READYZ_CHECK_DAEMONS` | `true` _(container)_ / `false` _(binary)_ | No | Enable live Postfix `:587` banner & OpenDKIM `:8891` probes in `GET /readyz` |
| `OPENDKIM_ADDR` | `127.0.0.1:8891` | No | OpenDKIM milter address probed by `/readyz` |
| `REDIS_URL` | `redis://127.0.0.1:6379` | No | Redis connection URI (when `BUFFER_TYPE=redis`) |
| `INBOUND_WEBHOOK_URL` | _(disabled)_ | No | HTTP webhook endpoint receiving piped inbound `.eml` payloads |
| `RELAY_INTEGRITY_SECRET` | _(generated)_ | No | Shared secret for `X-Relay-Signature` HMAC-SHA256 authentication |
| `UPSTREAM_SMART_HOST` | _(none)_ | No | Optional upstream smart-host (`host:port` or `[host]:port`; normalized automatically) |
| `UPSTREAM_AUTH_USER` | _(none)_ | No | Upstream relay SASL username |
| `UPSTREAM_AUTH_PASS` | _(none)_ | No | Upstream relay SASL password |
| `SMTP_TLS_SECURITY_LEVEL` | `may` / `encrypt` | No | Outbound SMTP TLS level (defaults to `encrypt` when `UPSTREAM_SMART_HOST` is set, else `may`) |
| `SMTP_TLS_LOGLEVEL` | `1` | No | Postfix outbound TLS diagnostic log verbosity |
| `DESTINATION_CONCURRENCY_LIMIT` | `5` | No | Max concurrent outbound Postfix deliveries per destination domain |
| `DESTINATION_RATE_DELAY` | `0s` | No | Optional delay between deliveries to the same domain (`>0s` auto-raises `DESTINATION_FAILED_COHORT_LIMIT` to `20`) |
| `SUBMISSION_CONN_RATE_LIMIT` | `500` | No | Per-client connection rate limit (per 60s) on authenticated Port 587 submission |
| `SUBMISSION_MSG_RATE_LIMIT` | `5000` | No | Per-client message rate limit (per 60s) on authenticated Port 587 submission |
| `MAX_MESSAGE_SIZE` | `26214400` | No | Maximum message size limit in bytes (default: 25 MB; enforced on raw & Quoted-Printable encoded size) |
| `GOMEMLIMIT` | `192MiB` _(prod compose)_ | No | Go runtime soft memory limit to stay cleanly under the `384M` container cap |

### Multi-Tenant DKIM Key Naming
Mount keys read-only (`:ro`) under `/etc/opendkim/keys` or `/etc/relay/dkim`. Keys are staged at boot into `/var/run/opendkim/keys` (`0400 opendkim:opendkim`) without mutating host mounts:
* `<selector>._domainkey.<domain>.private` — explicit selector + domain (recommended for multi-tenant)
* `<domain>--<selector>.private` — alternate explicit domain + selector (Punycode `xn--` safe)
* `<domain>.private` — uses `DKIM_SELECTOR` (safe for multi-level TLDs like `example.co.uk.private`)
* `<selector>.private` — uses `RELAY_DOMAIN` (e.g., `relay.private`)

---

## Security & DevSecOps

`drop-relay` is engineered for mission-critical infrastructure with strict security gating:

* **Fail-Closed Defaults & Least-Privilege Isolation**: `POST /v1/send` fails closed when `RELAY_API_KEY` is unset and `config.Load()` fails fast on invalid configuration; `/usr/local/bin/relay` runs as unprivileged user `relay` (`UID 10001` via `su-exec`) without access to DKIM keys, `sasldb2`, or `UPSTREAM_AUTH_PASS`; Compose binds `:8080`, `:587`, and Redis `:6379` to `127.0.0.1` by default, enables `no-new-privileges:true`, drops all Linux capabilities (`cap_drop: [ALL]`), and retains only the 8 minimal caps needed by Postfix/OpenDKIM (`NET_BIND_SERVICE`, `SETUID`, `SETGID`, `DAC_OVERRIDE`, `CHOWN`, `FOWNER`, `FSETID`, `KILL`).
* **Automated CVE Scans & Alpine Runtime Gates**: Continuous vulnerability, misconfiguration, and secret scanning via **Aqua Security Trivy** on Alpine 3.22, plus Go `1.26` `-race` and live 8-cap in-container Postfix, Alpine BusyBox `mail-ingest.sh` HMAC, and `postfix_master_alive` crash supervision testing in CI.
* **Submission-Only Header Scrubbing & Modern SASL**: Dedicated `subcleanup` PCRE filter on `:587` sanitizes internal `Received` headers via `REPLACE` and strips client `User-Agent`/`X-Mailer` metadata while keeping inbound Port 25 mail untouched for DKIM verification; `:587` restricts SASL to `PLAIN`/`LOGIN` over mandatory STARTTLS (deprecated MD5 SASL plugins removed).

To run local security audits:
```bash
make scan        # Full security audit (filesystem + container image)
make scan-fs     # Filesystem, Go dependencies & secret scan
make scan-image  # Container image CVE scan
```

Review our full security policy and vulnerability disclosure procedures in **[SECURITY.md](SECURITY.md)**.

---

## Contributing

We welcome contributions adhering to our **Zero-Bloat** and **Config-First** standards. Review the **[Contributing Guide](CONTRIBUTING.md)** for development setup, testing requirements, and PR workflows.

```bash
make test       # Run unit test suite
make test-race  # Run unit tests with race detection
make test-e2e   # Run synthetic end-to-end integration test suite
make lint       # Run static analysis (go vet)
```

---

## License

Licensed under the **Apache 2.0 License**. See [LICENSE](LICENSE) for details.  
Maintained by **[Dropin Labs](https://github.com/dropin-labs)**.
