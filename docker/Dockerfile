# ==============================================================================
# DROP-RELAY — MULTI-STAGE DOCKERFILE
# ==============================================================================

# ── Stage 1: Go Compiler ──────────────────────────────────────────────────────
FROM golang:1.26-alpine AS builder

WORKDIR /src

# Cache dependencies
COPY go.mod go.sum ./
RUN go mod download

# Compile static binary
COPY . .
ARG VERSION=0.2.2
RUN CGO_ENABLED=0 GOOS=linux go build \
    -trimpath \
    -ldflags="-s -w -X main.Version=${VERSION}" \
    -o /bin/relay ./cmd/relay

# ── Stage 2: Hardened Runtime ─────────────────────────────────────────────────
FROM alpine:3.22

# OCI Image Annotations
LABEL org.opencontainers.image.title="drop-relay" \
    org.opencontainers.image.description="High-throughput, sovereign mail transfer agent (MTA), automated OpenDKIM signing engine, and inbound webhook delivery proxy for modern container architectures." \
    org.opencontainers.image.url="https://github.com/dropin-labs/drop-relay" \
    org.opencontainers.image.source="https://github.com/dropin-labs/drop-relay" \
    org.opencontainers.image.documentation="https://github.com/dropin-labs/drop-relay#readme" \
    org.opencontainers.image.licenses="Apache-2.0"

# Upgrade base packages for CVE remediation and install Postfix, OpenDKIM, Cyrus SASL (PLAIN/LOGIN), and runtime utilities
RUN apk upgrade --no-cache && apk add --no-cache \
    postfix \
    postfix-pcre \
    opendkim \
    opendkim-utils \
    cyrus-sasl \
    cyrus-sasl-login \
    ca-certificates \
    bash \
    curl \
    gettext \
    openssl \
    netcat-openbsd \
    su-exec

# Dedicated unprivileged user for the Go ingestion/dispatch daemon
RUN addgroup -S -g 10001 relay \
    && adduser -S -D -H -u 10001 -G relay -s /sbin/nologin relay

# Directory scaffold & permissions
RUN mkdir -p /var/spool/postfix \
    && mkdir -p /var/spool/drop-relay \
    && mkdir -p /var/run/opendkim \
    && mkdir -p /etc/opendkim/keys \
    && mkdir -p /etc/relay/dkim \
    && mkdir -p /etc/sasl2 \
    && mkdir -p /etc/drop-relay \
    && chown -R opendkim:opendkim /var/run/opendkim /etc/opendkim /etc/relay/dkim \
    && chown -R relay:relay /var/spool/drop-relay \
    && chmod 755 /var/run/opendkim \
    && chmod 750 /etc/opendkim/keys /etc/relay/dkim /var/spool/drop-relay

# Copy configuration blueprints and runtime templates
COPY config/postfix/main.cf.tpl /etc/postfix/main.cf.tpl
COPY config/postfix/master.cf.tpl /etc/postfix/master.cf.tpl
COPY config/postfix/header_checks.pcre /etc/postfix/header_checks.pcre
COPY config/opendkim.conf.tpl /etc/opendkim/opendkim.conf

# Copy compiled binary and supervisor scripts
COPY --from=builder /bin/relay /usr/local/bin/relay
COPY scripts/mail-entrypoint.sh /usr/local/bin/mail-entrypoint.sh
COPY scripts/mail-ingest.sh /usr/local/bin/mail-ingest.sh

RUN chmod +x /usr/local/bin/mail-entrypoint.sh /usr/local/bin/mail-ingest.sh /usr/local/bin/relay

# Container defaults are applied before YAML/env overrides inside mail-entrypoint.sh
# (config.Load defaults BUFFER_TYPE=disk; export-env -default-readyz-check-daemons defaults READYZ_CHECK_DAEMONS=true)
# so mounted YAML files are never silently shadowed by image-level ENV directives.

# Port 25 (Inbound MX), Port 587 (SMTP Submission), Port 8080 (Ingestion HTTP API)
EXPOSE 25 587 8080

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD sh -c 'PORT=$(cat /run/drop-relay.port 2>/dev/null || echo "${RELAY_PORT_HTTP:-8080}"); wget -qO /dev/null "http://127.0.0.1:${PORT}/readyz"' || exit 1

STOPSIGNAL SIGTERM

ENTRYPOINT ["/usr/local/bin/mail-entrypoint.sh"]
