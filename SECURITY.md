# Security Policy & DevSecOps Architecture

`drop-relay` is engineered for critical, sovereign email delivery and webhook bridging. Security, cryptographic integrity, and supply chain assurance are foundational pillars.

---

## Supported Versions

Only the latest minor release line receives proactive security patches:

| Version | Supported          |
| :------ | :----------------- |
| `0.2.x` | :white_check_mark: |
| `< 0.2` | :x:                |

---

## Reporting Vulnerabilities

If you discover a security vulnerability in `drop-relay`, please report it responsibly:

* **GitHub Security Advisory**: Open a private advisory at [`https://github.com/dropin-labs/drop-relay/security/advisories/new`](https://github.com/dropin-labs/drop-relay/security/advisories/new).
* **Direct Email**: Send encrypted details to `security@dropin.rw`.

### Response SLA
* **Initial Assessment**: Within 24 hours.
* **Fix & Advisory Disclosure**: Within 72 hours for Critical/High severity CVEs.

Please do not disclose vulnerabilities publicly until a patch and advisory have been published.

---

## DevSecOps & Automated Vulnerability Scanning

`drop-relay` implements continuous security auditing via **Aqua Security Trivy**:

### 1. Multi-Vector Scanning Scope
* **Container Image (`scan-type: image`)**: Scans runtime OS packages (Alpine Linux) and compiled Go static binaries for known CVEs.
* **Repository Filesystem (`scan-type: fs`)**: Scans Go module dependencies (`go.mod`, `go.sum`) for supply-chain vulnerabilities.
* **Secret Leak Detection (`scanners: secret`)**: Scans commits, configs, and fixtures for credentials, private keys, or tokens.
* **Misconfiguration Audit (`scanners: misconfig`)**: Validates Dockerfiles, Compose specs, and GitHub Actions workflows against CIS benchmarks.

### 2. Zero-Tolerance Severity Gate
CI/CD workflows strictly enforce exit code `1` on **HIGH** or **CRITICAL** findings:

```yaml
# trivy.yaml
exit-code: 1
severity:
  - HIGH
  - CRITICAL
ignore-unfixed: true
```

* **SARIF Integration**: All scans output SARIF (`security-events: write`) uploaded directly to GitHub Advanced Security tab.
* **Release Gate**: Multi-arch publishing to GitHub Container Registry (`ghcr.io`) is gated behind a clean Trivy scan.

### 3. Local Security Auditing
Developers and platform engineers can reproduce CI scans locally without installing Trivy:

```bash
# Run full scan (filesystem + container image)
make scan

# Run repository filesystem and Go dependency scan only
make scan-fs

# Run container image CVE scan only
make scan-image

# Run direct CLI script with custom thresholds
./scripts/security-scan.sh --severity CRITICAL --format table
```

---

## Defense-in-Depth Architecture

1. **Minimal Surface Footprint**:
   Multi-stage build packaging a static Go binary into `alpine:3.22` (with `apk upgrade --no-cache`) yielding a compact runtime with 0 known HIGH/CRITICAL CVEs.
2. **Fail-Closed Auth & Capability Isolation**:
   * `POST /v1/send` fails closed when `RELAY_API_KEY` is unset (opt-in `ALLOW_INSECURE_NO_AUTH=true` for local development only), and Compose binds `:8080`, `:587`, and Redis `:6379` to `127.0.0.1` by default.
   * Containers set `no-new-privileges:true`, drop all capabilities (`cap_drop: [ALL]`), and retain only the set needed for MTA socket binding and Postfix/OpenDKIM privilege management (`NET_BIND_SERVICE`, `SETUID`, `SETGID`, `DAC_OVERRIDE`, `CHOWN`, `FOWNER`, `FSETID`, `KILL`, `SYS_CHROOT`; removing unused `SYS_CHROOT` and running `relay` non-root are tracked in [#6](https://github.com/dropin-labs/drop-relay/issues/6)).
3. **Submission-Only Header Hygiene**:
   Dedicated Postfix `subcleanup` PCRE filter (`config/postfix/header_checks.pcre`) sanitizes internal RFC 1918/loopback `Received` hops via `REPLACE` and strips client `User-Agent`/`X-Mailer` headers on `:587` while keeping inbound Port 25 envelopes untouched.
4. **Cryptographic Validation & Trust Boundaries**:
   * Outbound emails signed with 2048-bit RSA DKIM keys (`relaxed/relaxed`, fail-closed `milter_default_action=tempfail` on `:587`, loopback-only OpenDKIM `TrustedHosts`).
   * Inbound pipe bridge computes HMAC-SHA256 (`X-Relay-Signature`) across raw `.eml` payloads with fail-closed `EX_TEMPFAIL` on `/tmp` or OpenSSL errors.
   * Upstream smart-host credentials compiled to `0600` `sasl_passwd.lmdb` with plaintext source deleted.
