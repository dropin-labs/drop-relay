# drop-relay Architecture

High-throughput, self-contained mail transfer agent (MTA) and deliverability proxy engineered for containerized workloads.

---

## 1. System Pipeline

```
OUTBOUND PATH
[Client App] ──(HTTP POST :8080/v1/send)──► [Ingestion Engine] ──► [Disk Spool Buffer]
                                             (Fail-Closed Auth,     spool/{ready,scheduled,
                                              RFC 5321/5322,         dead-letter,corrupt,tmp}
                                              CWE-93 & 413 Guard)         │
                                                                          ▼
                                                              [Pooled SMTP Dispatcher]
                                                              (Reusable TLS+SASL, Deadlines,
                                                               4xx Retry / 5xx Dead-Letter)
                                                                          │
[Legacy App] ──(SMTP Submission :587)─────────────────────────────────────┴──► [Postfix submission :587]
                                                                                     │
                                                                                     ▼
                                                                             [subcleanup PCRE]
                                                                             (REPLACE internal Received,
                                                                              IGNORE client fingerprints)
                                                                                     │
                                                                                     ▼
                                                                             [OpenDKIM Milter :8891]
                                                                             (relaxed/relaxed RSA-2048,
                                                                              fail-closed tempfail on :587)
                                                                                     │
                                                                                     ▼
                                                                             [Postfix Queue Manager]
                                                                                     │
                                                  ┌──────────────────────────────────┴──────────────────────────────────┐
                                                  ▼                                                                     ▼
                                       [Direct MX Delivery]                                                  [Upstream Smart-Host]
                                       (Opportunistic TLS 1.2+)                                              (Mandatory TLS, [host]:port)
                                                  │                                                                     │
                                                  ▼                                                                     ▼
                                       [Remote Recipient MTA]                                                [Third-Party Provider]

INBOUND PATH
[External MTA] ──► [Postfix MX :25] ──► [OpenDKIM Verify] ──► [relay-ingest Pipe] ──► [Webhook Bridge] ──► [Client API]
                   (Port 25; bypasses   (Mode sv; loopback    (mail-ingest.sh)        (HMAC-SHA256)
                    subcleanup)          TrustedHosts only)
```

---

## 2. Ingestion & Delivery Internals

### 2.1 Outbound Channels
1. **REST API (`POST /v1/send`)**: Accepts JSON payloads with fail-closed Bearer authentication (`Authorization: Bearer <RELAY_API_KEY>`), running as dedicated non-root user `relay` (`UID 10001`). Strictly parses and canonicalizes `From`/`To`/`Cc`/`Bcc` addresses, rejects CRLF/NUL injection and protected-header overrides (`422`), enforces raw and Quoted-Printable expanded size bounds (`413`), generates collision-free CSPRNG message IDs, and atomically spools to the constant-RAM directory-indexed `DiskBuffer` (`spool/{ready,scheduled,dead-letter,corrupt,tmp}`). Configuration is unified across YAML and environment variables via `relay export-env` with fail-fast startup validation, and queue backlog is exposed directly to Prometheus via self-updating `GaugeFunc` collectors (`relay_queue_depth`, `relay_queue_ready`, `relay_queue_scheduled`). A pool of persistent SMTP workers (`DISPATCHER_CONCURRENCY`, default `6`) reuses STARTTLS+SASL sessions to local Postfix `:587` with strict socket deadlines (`SMTP_TIMEOUT`, default `30s`), proactively sends clean SMTP `QUIT` after `sessionIdleTTL` (`30s`) of inactivity (returning to zero-timer dormant blocking instead of pinning Postfix `smtpd` child processes until Postfix's 5-minute `smtpd_timeout`), and classifies `4xx` for capped backoff retry and `5xx` for immediate dead-lettering.
2. **SMTP Submission (`:587`)**: RFC 6409 submission daemon. Requires explicit STARTTLS (`!SSLv2, !SSLv3, !TLSv1, !TLSv1.1`) and Cyrus SASL authentication (`PLAIN`/`LOGIN` via `sasldb2`), rejects non-FQDN recipients, applies dedicated submission rate limits (`SUBMISSION_CONN_RATE_LIMIT=500`, `SUBMISSION_MSG_RATE_LIMIT=5000`), routes through `subcleanup`, and enforces fail-closed DKIM signing (`milter_default_action=tempfail`).

### 2.2 Header Sanitization & Privacy
Outbound submissions on `:587` pass through a dedicated Postfix `subcleanup` service (`header_checks.pcre`) before OpenDKIM signing, leaving inbound Port 25 mail bit-for-bit untouched for DKIM verification. Per Postfix `MILTER_README`, Postfix's internal `Received:` header is sanitized with `REPLACE` (never `IGNORE`), while client fingerprint headers are stripped:

```pcre
# Sanitize internal RFC 1918 / loopback Received hops with anchored IP octets
/^\s*Received:.*((?<![0-9.])10\.\d{1,3}\.\d{1,3}\.\d{1,3}(?![0-9.])|...|(?<![0-9.])127\.0\.0\.1(?![0-9.])|\[::1\]|\blocalhost\b)/ REPLACE Received: from authenticated-client (localhost [127.0.0.1])
# Strip client fingerprint headers on outbound submission
/^\s*(User-Agent|X-Mailer|X-Originating-IP|X-Client-IP):/ IGNORE
```

### 2.3 Cryptography & Signing
- **Milter Protocol**: Postfix interfaces with OpenDKIM daemon over internal loopback socket (`inet:127.0.0.1:8891`).
- **Fail-Closed Outbound Signing**: Port 587 sets `-o milter_default_action=tempfail` so outbound mail is deferred rather than sent unsigned if OpenDKIM is unavailable; Port 25 retains `accept` for inbound continuity.
- **Loopback Trust Boundary**: `TrustedHosts` (`InternalHosts` / `ExternalIgnoreList`) defaults strictly to `127.0.0.1`, `::1`, `localhost` (SASL-authenticated `:587` clients are signed automatically via milter auth macros; optional extras via `OPENDKIM_EXTRA_TRUSTED_HOSTS`).
- **Canonicalization**: Enforces `relaxed/relaxed` for both header and body hashes (`bh=`), preventing DKIM invalidation caused by upstream MTA whitespace and QP transformations.
- **Oversigning**: `OversignHeaders From` prevents replay attacks that append secondary malicious `From` headers.

### 2.4 Inbound Ingestion Pipeline
1. Inbound connections land on TCP port 25. Postfix enforces `smtpd_recipient_restrictions` rejecting non-FQDN/unknown recipient domains and unauthorized relaying, and verifies inbound DKIM signatures via OpenDKIM (`Mode sv`) without header mutation.
2. Accepted messages for `$mydomain` are handed to the `relay-ingest` pipe transport (`/usr/local/bin/mail-ingest.sh`) *(replacement with an in-process Go LMTP server + pre-queue recipient verifier is tracked in [#4](https://github.com/dropin-labs/drop-relay/issues/4))*.
3. The bridge writes safely to an Alpine BusyBox-compatible `mktemp` file (`/tmp/relay_inbound.eml.XXXXXX`, returning `EX_TEMPFAIL` on `/tmp` ENOSPC or OpenSSL errors) and calculates an HMAC-SHA256 signature of the raw `.eml` payload using `RELAY_INTEGRITY_SECRET` (loaded via shell-quoted `/etc/drop-relay/inbound.env`).
4. Payload is delivered to `INBOUND_WEBHOOK_URL` as `Content-Type: message/rfc822` with `--connect-timeout 5 --max-time 20` and headers:
   - `X-Relay-Signature`: Hex-encoded HMAC-SHA256.
   - `X-Relay-Sender`: Envelope sender (RFC 5321 MAIL FROM).
   - `X-Relay-Recipient`: Envelope recipient (RFC 5321 RCPT TO).
5. The pipe script maps HTTP response codes to POSIX `<sysexits.h>` statuses:
   - `200..204` -> `EX_OK` (0): Postfix discards spool entry; delivery successful.
   - `404` -> `EX_NOUSER` (67): Postfix generates hard bounce (550 User unknown).
   - Any other code or network timeout -> `EX_TEMPFAIL` (75): Message stays in Postfix spool and retries with backoff.

### 2.5 Container Process Supervision
`scripts/mail-entrypoint.sh` supervises all three critical daemons (`relay`, Postfix `master`, and `opendkim`) every 2 seconds. Postfix liveness is verified via zero-fork, zombie-safe `/proc/<pid>/status` inspection (`postfix_master_alive` reading `/var/spool/postfix/pid/master.pid` with `pidof master` fallback) rather than invoking `postfix status`, eliminating `postlog` syslog flooding while ensuring any fatal daemon crash triggers clean shutdown and non-zero container exit for orchestrator restart.

---

## 3. Design Decisions & Rationale

| Architecture Choice | Selection | Alternative Evaluated | Engineering Rationale |
|:---|:---|:---|:---|
| **MTA Core Engine** | Postfix 3.9+ | Haraka / Exim / Custom Go daemon | Battle-tested RFC conformance, unmatched queue isolation, robust kernel-level socket management, low memory footprint (<65MB). |
| **Milter System** | OpenDKIM | Rspamd / dkimpy | Dedicated, single-responsibility C daemon with native POSIX milter protocol support and minimal resource consumption. |
| **Submission Auth** | Cyrus SASL (`sasldb2`) | Dovecot / PAM / LDAP | Independent, lightweight credential database with zero external daemon runtime dependencies. |
| **Inbound Integration**| Pipe transport (`relay-ingest`) | Go LMTP (planned in [#4](https://github.com/dropin-labs/drop-relay/issues/4)) | Simple event-driven HTTP delivery backed by Postfix spool backoff; migrating to in-process Go LMTP in v0.3.0. |
| **Queue Resilience** | Directory-Indexed Disk Spool (`DiskBuffer`) | Pure In-Memory FIFO / Embedded DB | Pure-stdlib crash durability with constant RAM (only IDs/timestamps indexed in memory; bodies read lazily), single min-heap timer, and dead-letter quarantine; Redis Streams rewrite ([#3](https://github.com/dropin-labs/drop-relay/issues/3)) and Kafka ([#7](https://github.com/dropin-labs/drop-relay/issues/7)) planned for multi-node scale-out. |

---

## 4. Deliverability, Reputation & Backoff Policy

### 4.1 Connection & Destination Limits
To balance throughput with high IP reputation and prevent remote rate-limit blacklisting:

```ini
# Concurrent connections per remote domain (configurable)
default_destination_concurrency_limit = 5        # DESTINATION_CONCURRENCY_LIMIT
# Delivery delay per destination (0s default so concurrency=5 is active;
# setting >0s for IP warm-up automatically raises failed_cohort_limit to 20)
default_destination_rate_delay = 0s              # DESTINATION_RATE_DELAY
default_destination_concurrency_failed_cohort_limit = 1  # auto 20 if rate_delay > 0

# Port 25 public inbound anvil anti-abuse limits (per 60s)
smtpd_client_connection_rate_limit = 30
smtpd_client_message_rate_limit = 100

# Port 587 authenticated submission limits (per 60s, configurable)
submission: smtpd_client_connection_rate_limit = 500   # SUBMISSION_CONN_RATE_LIMIT
submission: smtpd_client_message_rate_limit = 5000     # SUBMISSION_MSG_RATE_LIMIT
```

### 4.2 Retry & Backoff Schedule
Failed delivery attempts follow a truncated exponential backoff schedule managed by Postfix `qmgr`:

$$\text{RetryInterval}(n) = \min\left(4000\text{s},\; 300\text{s} \times 2^{n-1}\right)$$

- **Initial retry**: 300 seconds (5 minutes).
- **Secondary retry**: 600 seconds (10 minutes).
- **Subsequent retries**: Exponential scaling up to 4,000 seconds (~66 minutes).
- **Maximal Queue Lifetime (`maximal_queue_lifetime`)**: 2 days. Undeliverable messages are returned to sender as a Delivery Status Notification (DSN) bounce.
- **Bounce Queue Lifetime (`bounce_queue_lifetime`)**: 1 day.

### 4.3 FCrDNS & Authentication Alignment Matrix
For 10/10 deliverability scoring (avoiding Gmail/Yahoo spam filtering):
- **HELO/EHLO**: Must match `RELAY_HOSTNAME` (e.g. `mail.example.com`).
- **Forward-Confirmed Reverse DNS (FCrDNS)**:
  $$\text{PTR}(\text{VPS\_IP}) \equiv \text{RELAY\_HOSTNAME} \quad \land \quad \text{A}(\text{RELAY\_HOSTNAME}) \equiv \text{VPS\_IP}$$
- **SPF Alignment**: Domain in `RFC 5321.MailFrom` must publish `v=spf1 ip4:<VPS_IP> ~all`.
- **DKIM Alignment**: Domain in `RFC 5322.From` must match the signing domain in DKIM tag `d=`.
- **DMARC Policy**: Published at `_dmarc.<domain>` enforcing SPF/DKIM alignment with `p=quarantine` or `p=reject`.
