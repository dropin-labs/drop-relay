# Changelog

All notable changes to `drop-relay` are documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

---

## [0.2.2] — 2026-12-29

100% backward-compatible drop-in patch release resolving three live-container issues observed in Alpine `3.22` production environments, adding permanent Alpine CI regression gates, and expanding release distribution.

### Fixed
* **Inbound Pipe Bridge (`scripts/mail-ingest.sh`):** Changed temporary file template from `/tmp/relay_inbound.XXXXXX.eml` to `/tmp/relay_inbound.eml.XXXXXX` to satisfy Alpine `3.22` BusyBox `v1.37.0` `mktemp` (which strictly requires trailing `XXXXXX`), preventing `dsn=4.3.0` inbound deferrals (`mktemp: : Invalid argument`).
* **Postfix Supervisor Syslog Flood (`scripts/mail-entrypoint.sh`):** Replaced 2-second `postfix status` polling with zero-fork, zombie-safe `/proc/<pid>/status` inspection (`postfix_master_alive` with `pidof master` fallback), eliminating ~43,200 `the Postfix mail system is running` syslog lines/day that previously rotated BusyBox's 200 KB `/var/log/mail.log` every ~65 minutes while preserving 2-second crash detection.
* **Pooled SMTP Idle Session Reap (`internal/dispatcher/dispatcher.go`):** Bounded `Dispatcher.worker` dequeue waits by remaining `sessionIdleTTL` (`30s`) while holding an open SMTP session so workers send clean SMTP `QUIT` on idleness (freeing Postfix `smtpd` child processes instead of pinning slots for 5 minutes until `NOQUEUE: timeout after END-OF-MESSAGE`) and return to zero-timer dormant blocking when idle.

### Added
* **In-Container Alpine Regression Gates (`.github/workflows/ci.yml`):** Live `su-exec nobody:nobody /usr/local/bin/mail-ingest.sh` HMAC/temp-file checks, zero Postfix status syslog flood assertion, and `kill -9 $(pidof master)` supervisor non-zero exit verification inside the hardened 8-capability Alpine container.
* **Rolling Minor OCI Tag & Cross-Platform Static Packages (`.github/workflows/publish.yml`):** Publishes rolling minor tag `ghcr.io/dropin-labs/drop-relay:0.2` alongside `:0.2.2` and `:latest` (`linux/amd64`, `linux/arm64`), scopes GitHub Actions permissions per job (`contents: read` default), and uploads `CGO_ENABLED=0` static binary archives (`linux/amd64`, `linux/arm64`, `darwin/amd64`, `darwin/arm64`) with `SHA256SUMS.txt` on every release.

---

## [0.2.1] — 2026-12-29

Completes Milestone **v0.2.1 — Observability, Config Integrity & CI/DX** ([#5](https://github.com/dropin-labs/drop-relay/issues/5), [#6](https://github.com/dropin-labs/drop-relay/issues/6), [PR #8](https://github.com/dropin-labs/drop-relay/pull/8)). 100% backward-compatible upgrade from `v0.2.0` (including automatic non-root spool ownership migration).

### Added
* **Atomic Prometheus Queue Collector (`internal/metrics`):** Single `prometheus.Collector` emitting consistent point-in-time `relay_queue_depth`, `relay_queue_ready`, and `relay_queue_scheduled` gauges directly on `GET /metrics` scrapes without requiring `/healthz` polling.
* **Unified Configuration Authority (`relay export-env`):** Hydrates Docker secrets, optional mounted YAML (`RELAY_CONFIG` / `/etc/drop-relay/config.yaml`), and environment variables through one Go parser (`Defaults -> YAML -> Secrets/Env`) so Postfix, OpenDKIM, and `relay` share identical resolved settings.
* **YAML-Aware Container Healthchecks:** Writes resolved HTTP port to `/run/drop-relay.port` for Docker `HEALTHCHECK` probing of custom ports.

### Changed & Hardened
* **Non-Root `relay` Daemon (`UID 10001`):** Runs `/usr/local/bin/relay` via `su-exec relay:relay` with `UPSTREAM_AUTH_USER`/`UPSTREAM_AUTH_PASS` stripped and zero read access to DKIM keys, `sasldb2`, or `sasl_passwd.lmdb`.
* **Least-Privilege Runtime:** Dropped unused `SYS_CHROOT` from Compose manifests (8 minimal caps), removed deprecated `CRAM-MD5`/`DIGEST-MD5` SASL plugins (`mech_list: PLAIN LOGIN` over mandatory STARTTLS), added `.dockerignore`, and pinned `FROM golang:1.26-alpine`.
* **Fail-Fast Validation:** Strict startup validation for numeric, boolean, and duration parameters plus CR/LF/NUL control-character rejection across all string config fields.
* **CI/CD Hardening:** Aligned CI to Go `1.26` with `-race`, added live 8-cap in-container Postfix/OpenDKIM/YAML smoke tests, dynamically injected `ARG VERSION` in `publish.yml` with regex validation against expression injection, and unified `security-scan.sh` to `ghcr.io/dropin-labs/drop-relay:latest`.

### Fixed
* Guarded `relay generate-dkim` / `GenerateDKIMKeyPair` with `O_EXCL` and atomic `-force` replacement of `0400` keys.
* Fixed `scripts/generate-dkim.sh` default selector (`relay`), positional arg 2, multi-tenant naming, `--force`, and portable `mktemp`; fixed `scripts/verify-dns.sh` positional IPv4/hostname detection, option guards, and case-insensitive SPF counting.

---

## [0.2.0] — 2026-12-20

Major production security, durability, and throughput hardening release.

### Added
* **Constant-RAM Directory-Indexed `DiskBuffer`:** Partitioned `spool/{ready,scheduled,dead-letter,corrupt,tmp}` with lazy body reads, single min-heap timer, atomic `fsync` + rename persistence, separate ready/scheduled quotas (`503 Service Unavailable`), capped exponential backoff, dead-letter quarantine (`relay_messages_dead_lettered_total`), and legacy flat-spool migration.
* **Pooled SMTP Dispatch & Supervision:** Reusable per-worker STARTTLS+SASL sessions with per-transaction `net.Conn` deadlines, `4xx`/`5xx` classification, graceful shutdown drain, full 3-daemon supervision (`relay`, `postfix`, `opendkim`), and daemon-aware `/readyz` probes.
* **Submission-Only Header Hygiene (`subcleanup`):** Isolated header scrubbing to `:587` using `REPLACE` on internal RFC 1918/loopback `Received` hops and `IGNORE` on client fingerprints, preserving inbound Port 25 DKIM signatures.

### Changed & Hardened
* **Fail-Closed Ingestion Auth & Validation:** `POST /v1/send` fails closed when `RELAY_API_KEY` is unset (opt-in `ALLOW_INSECURE_NO_AUTH=true`), enforces RFC 5321/5322 address parsing, blocks CWE-93 CRLF/NUL and protected-header injection, enforces `413` raw + Quoted-Printable expanded size bounds, and generates collision-free CSPRNG message IDs.
* **OpenDKIM & Postfix Delivery Fixes:** Fail-closed `milter_default_action=tempfail` on `:587`, loopback-only `TrustedHosts`, unambiguous multi-tenant DKIM key discovery without mutating `:ro` host mounts, normalized `[host]:port` smart-host syntax, `0600` `sasl_passwd.lmdb` with plaintext removal, `DESTINATION_RATE_DELAY=0s` default (auto-raising `failed_cohort_limit=20` when non-zero), raised `:587` `anvil` limits, and hardened `mail-ingest.sh` ENOSPC/OpenSSL error checks.

---

## [0.1.2] — 2026-10-27

### Changed
* Decoupled sovereign container entrypoint and runtime configuration (`scripts/mail-entrypoint.sh`).
* Added multi-arch (`linux/amd64`, `linux/arm64`) GitHub Container Registry publishing with pre-publish Trivy CVE gating.

---

## [0.1.1] — 2026-10-27

### Added & Fixed
* Added persistent disk spool buffer and scheduled delivery (`delay` / `send_at`).
* Hardened OpenDKIM key discovery and container defaults.

---

## [0.1.0] — 2026-10-27

### Added
* Initial sovereign dual-interface mail relay release (HTTP REST API `:8080`, RFC 6409 SMTP submission `:587`, Postfix + OpenDKIM signing, Port 25 inbound HMAC-SHA256 webhook pipe bridge, Prometheus `/metrics`, and `verify-dns.sh` deliverability doctor).

[0.2.2]: https://github.com/dropin-labs/drop-relay/compare/v0.2.1...v0.2.2
[0.2.1]: https://github.com/dropin-labs/drop-relay/compare/v0.2.0...v0.2.1
[0.2.0]: https://github.com/dropin-labs/drop-relay/compare/v0.1.2...v0.2.0
[0.1.2]: https://github.com/dropin-labs/drop-relay/compare/v0.1.1...v0.1.2
[0.1.1]: https://github.com/dropin-labs/drop-relay/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/dropin-labs/drop-relay/releases/tag/v0.1.0
