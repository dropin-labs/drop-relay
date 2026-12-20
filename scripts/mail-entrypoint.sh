#!/bin/bash
# ==============================================================================
# DROP-RELAY — CONTAINER SUPERVISION & RUNTIME ENTRYPOINT
# ==============================================================================
set -euo pipefail

# Direct sub-command passthrough (e.g. 'generate-dkim', 'version', or shell execution)
if [[ $# -gt 0 && "$1" != "serve" ]]; then
    if [[ "$1" == "generate-dkim" || "$1" == "version" ]]; then
        exec /usr/local/bin/relay "$@"
    elif [[ "$1" == "relay" ]]; then
        shift
        exec /usr/local/bin/relay "$@"
    else
        exec "$@"
    fi
fi

# Mirror Postfix syslog to container stdout
mkdir -p /var/log
touch /var/log/mail.log
syslogd -O /var/log/mail.log 2>/dev/null || true
tail -n 0 -F /var/log/mail.log 2>/dev/null &

echo "======================================================================"
echo "                   DROP-RELAY RUNTIME SUPERVISOR                     "
echo "======================================================================"

# ── 1. Resolve Identity & Network Context ─────────────────────────────────────
export RELAY_DOMAIN="${RELAY_DOMAIN:-example.com}"
export RELAY_HOSTNAME="${RELAY_HOSTNAME:-mail.${RELAY_DOMAIN}}"
export RELAY_PORT_HTTP="${RELAY_PORT_HTTP:-8080}"
export SMTP_USER="${SMTP_USER:-relay_user}"
export DKIM_SELECTOR="${DKIM_SELECTOR:-relay}"
export MAX_MESSAGE_SIZE="${MAX_MESSAGE_SIZE:-26214400}"
export SMTP_TLS_LOGLEVEL="${SMTP_TLS_LOGLEVEL:-1}"
export BUFFER_TYPE="${BUFFER_TYPE:-disk}"
export DESTINATION_CONCURRENCY_LIMIT="${DESTINATION_CONCURRENCY_LIMIT:-5}"
export DESTINATION_RATE_DELAY="${DESTINATION_RATE_DELAY:-0s}"
if [[ -z "${DESTINATION_FAILED_COHORT_LIMIT:-}" ]]; then
    if [[ "$DESTINATION_RATE_DELAY" =~ ^0([[:alpha:]]*)?$ ]]; then
        export DESTINATION_FAILED_COHORT_LIMIT="1"
    else
        # Non-zero rate_delay forces concurrency=1; raise cohort limit so one transient error doesn't stall a domain for 5m
        export DESTINATION_FAILED_COHORT_LIMIT="20"
    fi
else
    export DESTINATION_FAILED_COHORT_LIMIT
fi
export SUBMISSION_CONN_RATE_LIMIT="${SUBMISSION_CONN_RATE_LIMIT:-500}"
export SUBMISSION_MSG_RATE_LIMIT="${SUBMISSION_MSG_RATE_LIMIT:-5000}"
if [[ -z "${SMTP_TLS_SECURITY_LEVEL:-}" ]]; then
    if [[ -n "${UPSTREAM_SMART_HOST:-}" ]]; then
        export SMTP_TLS_SECURITY_LEVEL="encrypt"
    else
        export SMTP_TLS_SECURITY_LEVEL="may"
    fi
else
    export SMTP_TLS_SECURITY_LEVEL
fi

# ── 2. Resolve Credentials & Secrets ──────────────────────────────────────────
if [[ -z "${SMTP_PASS:-}" ]]; then
    if [[ -f "/run/secrets/smtp_pass" ]]; then
        SMTP_PASS=$(tr -d '\n\r' < /run/secrets/smtp_pass)
    else
        SMTP_PASS=$(openssl rand -hex 16)
        echo "[INFO] Generated ephemeral submission password (redacted from logs)."
    fi
fi
export SMTP_PASS

if [[ -z "${RELAY_INTEGRITY_SECRET:-}" ]]; then
    if [[ -f "/run/secrets/relay_integrity_secret" ]]; then
        RELAY_INTEGRITY_SECRET=$(tr -d '\n\r' < /run/secrets/relay_integrity_secret)
    else
        RELAY_INTEGRITY_SECRET=$(openssl rand -hex 32)
    fi
fi
export RELAY_INTEGRITY_SECRET

if [[ -z "${RELAY_API_KEY:-}" ]]; then
    if [[ -f "/run/secrets/relay_api_key" ]]; then
        RELAY_API_KEY=$(tr -d '\n\r' < /run/secrets/relay_api_key)
        export RELAY_API_KEY
    fi
fi

# ── 3. Resolve or Generate TLS Certificates ───────────────────────────────────
export TLS_CERT_PATH="${TLS_CERT_PATH:-}"
export TLS_KEY_PATH="${TLS_KEY_PATH:-}"

if [[ -z "$TLS_CERT_PATH" ]] || [[ ! -f "$TLS_CERT_PATH" ]] || [[ -z "$TLS_KEY_PATH" ]] || [[ ! -f "$TLS_KEY_PATH" ]]; then
    # Check standard Let's Encrypt live certificates if mounted
    if [[ -f "/etc/letsencrypt/live/${RELAY_DOMAIN}/fullchain.pem" ]] && [[ -f "/etc/letsencrypt/live/${RELAY_DOMAIN}/privkey.pem" ]]; then
        TLS_CERT_PATH="/etc/letsencrypt/live/${RELAY_DOMAIN}/fullchain.pem"
        TLS_KEY_PATH="/etc/letsencrypt/live/${RELAY_DOMAIN}/privkey.pem"
        echo "[INFO] Using mounted Let's Encrypt certificates for ${RELAY_DOMAIN}"
    elif [[ -f "/etc/letsencrypt/live/${RELAY_HOSTNAME}/fullchain.pem" ]] && [[ -f "/etc/letsencrypt/live/${RELAY_HOSTNAME}/privkey.pem" ]]; then
        TLS_CERT_PATH="/etc/letsencrypt/live/${RELAY_HOSTNAME}/fullchain.pem"
        TLS_KEY_PATH="/etc/letsencrypt/live/${RELAY_HOSTNAME}/privkey.pem"
        echo "[INFO] Using mounted Let's Encrypt certificates for ${RELAY_HOSTNAME}"
    else
        echo "[INFO] Production TLS certificate not found. Generating ephemeral self-signed certificate..."
        mkdir -p /etc/postfix/ssl
        TLS_CERT_PATH="/etc/postfix/ssl/ephemeral.crt"
        TLS_KEY_PATH="/etc/postfix/ssl/ephemeral.key"
        if [[ ! -f "$TLS_CERT_PATH" ]]; then
            openssl req -x509 -nodes -days 365 -newkey rsa:2048 \
                -keyout "$TLS_KEY_PATH" \
                -out "$TLS_CERT_PATH" \
                -subj "/CN=${RELAY_HOSTNAME}/O=drop-relay" 2>/dev/null
            chmod 600 "$TLS_KEY_PATH"
            chmod 644 "$TLS_CERT_PATH"
        fi
    fi
fi
export TLS_CERT_PATH
export TLS_KEY_PATH

# ── 4. Configure Cyrus SASL Authentication ────────────────────────────────────
echo "[INFO] Initializing Cyrus SASL authentication database..."
mkdir -p /etc/sasl2
cat > /etc/sasl2/smtpd.conf <<'EOF'
pwcheck_method: auxprop
auxprop_plugin: sasldb
mech_list: PLAIN LOGIN CRAM-MD5 DIGEST-MD5
log_level: 3
EOF

rm -f /etc/sasl2/sasldb2
printf '%s' "$SMTP_PASS" | saslpasswd2 -p -c -u "$RELAY_DOMAIN" -a smtpd "$SMTP_USER"
printf '%s' "$SMTP_PASS" | saslpasswd2 -p -c -u "$RELAY_HOSTNAME" -a smtpd "$SMTP_USER"
printf '%s' "$SMTP_PASS" | saslpasswd2 -p -c -a smtpd "$SMTP_USER"

chown root:postfix /etc/sasl2/sasldb2
chmod 640 /etc/sasl2/sasldb2

# ── 5. OpenDKIM Cryptographic Key & Multi-Tenant Table Hydration ──────────────
echo "[INFO] Configuring OpenDKIM milter tables..."
RUNTIME_KEYS_DIR="/var/run/opendkim/keys"
mkdir -p "$RUNTIME_KEYS_DIR" /etc/opendkim
chmod 700 "$RUNTIME_KEYS_DIR"
chown -R opendkim:opendkim /var/run/opendkim

# Initialize tables
true > /etc/opendkim/KeyTable
true > /etc/opendkim/SigningTable
cat > /etc/opendkim/TrustedHosts <<EOF
127.0.0.1
::1
localhost
10.0.0.0/8
172.16.0.0/12
192.168.0.0/16
${RELAY_DOMAIN}
*.${RELAY_DOMAIN}
EOF

# Multi-tenant scanner: inspect both /etc/opendkim/keys and /etc/relay/dkim
# Keys are safely copied to the internal runtime directory so ownership (opendkim:opendkim)
# and permissions (0400) are enforced without modifying read-only host mounts (:ro).
REGISTERED_DOMAINS=""
for KEY_PATH in /etc/opendkim/keys/*.private /etc/relay/dkim/*.private; do
    [[ -f "$KEY_PATH" ]] || continue

    FILENAME=$(basename "$KEY_PATH" .private)
    CUR_SEL="$DKIM_SELECTOR"
    CUR_DOM="$RELAY_DOMAIN"

    if [[ "$FILENAME" == *"."* ]]; then
        # Format: selector.domain.com.private or domain.com.private
        DOT_COUNT=$(echo "$FILENAME" | tr -cd '.' | wc -c)
        if [[ "$DOT_COUNT" -gt 1 ]] && [[ "$FILENAME" != "mail."* ]] && [[ "$FILENAME" != "www."* ]]; then
            CUR_SEL=$(echo "$FILENAME" | cut -d'.' -f1)
            CUR_DOM=$(echo "$FILENAME" | cut -d'.' -f2-)
        else
            CUR_DOM="$FILENAME"
        fi
    elif [[ "$FILENAME" != "$DKIM_SELECTOR" ]]; then
        CUR_DOM="$FILENAME"
    fi

    RUNTIME_KEY="$RUNTIME_KEYS_DIR/${FILENAME}.private"
    cp "$KEY_PATH" "$RUNTIME_KEY"
    chown opendkim:opendkim "$RUNTIME_KEY"
    chmod 400 "$RUNTIME_KEY"

    RECORD_TAG="${CUR_SEL}._domainkey.${CUR_DOM}"
    echo "${RECORD_TAG} ${CUR_DOM}:${CUR_SEL}:${RUNTIME_KEY}" >> /etc/opendkim/KeyTable
    echo "*@${CUR_DOM} ${RECORD_TAG}" >> /etc/opendkim/SigningTable
    echo "*@*.${CUR_DOM} ${RECORD_TAG}" >> /etc/opendkim/SigningTable

    echo "${CUR_DOM}" >> /etc/opendkim/TrustedHosts
    echo "*.${CUR_DOM}" >> /etc/opendkim/TrustedHosts

    REGISTERED_DOMAINS="${REGISTERED_DOMAINS} ${CUR_DOM}(${CUR_SEL})"
done

# If no keys were found in mounted paths, generate ephemeral fallback key
PRIMARY_RUNTIME_KEY="$RUNTIME_KEYS_DIR/${DKIM_SELECTOR}.private"
if [[ -z "$REGISTERED_DOMAINS" ]]; then
    echo "[INFO] DKIM private key not found for ${RELAY_DOMAIN}. Generating 2048-bit RSA key..."
    /usr/local/bin/relay generate-dkim -domain "$RELAY_DOMAIN" -selector "$DKIM_SELECTOR" -out "$PRIMARY_RUNTIME_KEY"
    chown opendkim:opendkim "$PRIMARY_RUNTIME_KEY"
    chmod 400 "$PRIMARY_RUNTIME_KEY"

    RECORD_TAG="${DKIM_SELECTOR}._domainkey.${RELAY_DOMAIN}"
    echo "${RECORD_TAG} ${RELAY_DOMAIN}:${DKIM_SELECTOR}:${PRIMARY_RUNTIME_KEY}" >> /etc/opendkim/KeyTable
    echo "*@${RELAY_DOMAIN} ${RECORD_TAG}" >> /etc/opendkim/SigningTable
    echo "*@*.${RELAY_DOMAIN} ${RECORD_TAG}" >> /etc/opendkim/SigningTable

    REGISTERED_DOMAINS=" ${RELAY_DOMAIN}(${DKIM_SELECTOR})"
fi

echo "[INFO] OpenDKIM signing registered domains:${REGISTERED_DOMAINS}"

# Enforce secure directory and file permissions without stripping directory traversal (+x)
find /etc/opendkim /etc/relay/dkim -type d -exec chmod 750 {} + 2>/dev/null || true
find /etc/opendkim -maxdepth 1 -type f -exec chmod 640 {} + 2>/dev/null || true
find /etc/opendkim/keys /etc/relay/dkim -type f -name "*.private" -exec chmod 400 {} + 2>/dev/null || true
chown -R opendkim:opendkim /var/run/opendkim /etc/opendkim /etc/relay/dkim 2>/dev/null || true

# Enforce secure permissions on generated tables
chown opendkim:opendkim /etc/opendkim/KeyTable /etc/opendkim/SigningTable /etc/opendkim/TrustedHosts /etc/opendkim/opendkim.conf
chmod 640 /etc/opendkim/KeyTable /etc/opendkim/SigningTable /etc/opendkim/TrustedHosts /etc/opendkim/opendkim.conf

# ── 6. Inbound Webhook Configuration ──────────────────────────────────────────
mkdir -p /etc/drop-relay
cat > /etc/drop-relay/inbound.env <<EOF
INBOUND_WEBHOOK_URL="${INBOUND_WEBHOOK_URL:-}"
RELAY_INTEGRITY_SECRET="${RELAY_INTEGRITY_SECRET}"
EOF
chown root:nobody /etc/drop-relay/inbound.env
chmod 640 /etc/drop-relay/inbound.env

# Helper: normalize UPSTREAM_SMART_HOST into valid Postfix relayhost syntax ([host]:port or [host])
format_relayhost() {
    local raw="$1"
    raw="${raw#"${raw%%[![:space:]]*}"}"
    raw="${raw%"${raw##*[![:space:]]}"}"
    if [[ "$raw" =~ ^\[[^][]+\](:[0-9]+)?$ ]]; then
        printf '%s' "$raw"
    elif [[ "$raw" =~ ^([^:]+):([0-9]+)$ ]]; then
        printf '[%s]:%s' "${BASH_REMATCH[1]}" "${BASH_REMATCH[2]}"
    else
        printf '[%s]' "$raw"
    fi
}

# ── 7. Postfix Configuration Hydration ────────────────────────────────────────
echo "[INFO] Hydrating Postfix configuration templates..."
envsubst '${RELAY_HOSTNAME} ${RELAY_DOMAIN} ${TLS_CERT_PATH} ${TLS_KEY_PATH} ${MAX_MESSAGE_SIZE} ${SMTP_TLS_LOGLEVEL} ${SMTP_TLS_SECURITY_LEVEL} ${DESTINATION_CONCURRENCY_LIMIT} ${DESTINATION_RATE_DELAY} ${DESTINATION_FAILED_COHORT_LIMIT}' \
    < /etc/postfix/main.cf.tpl > /etc/postfix/main.cf
envsubst '${SUBMISSION_CONN_RATE_LIMIT} ${SUBMISSION_MSG_RATE_LIMIT}' \
    < /etc/postfix/master.cf.tpl > /etc/postfix/master.cf

# Optional Upstream Smart-Host Relay
if [[ -n "${UPSTREAM_SMART_HOST:-}" ]]; then
    FORMATTED_RELAYHOST=$(format_relayhost "$UPSTREAM_SMART_HOST")
    echo "[INFO] Configuring upstream smart-host relay: ${FORMATTED_RELAYHOST}..."
    cat >> /etc/postfix/main.cf <<EOF

# Upstream Smart Host Configuration
relayhost = ${FORMATTED_RELAYHOST}
EOF

    if [[ -n "${UPSTREAM_AUTH_USER:-}" ]] && [[ -n "${UPSTREAM_AUTH_PASS:-}" ]]; then
        DB_TYPE=$(postconf -h default_database_type 2>/dev/null || echo "lmdb")
        cat >> /etc/postfix/main.cf <<EOF
smtp_sasl_auth_enable = yes
smtp_sasl_password_maps = ${DB_TYPE}:/etc/postfix/sasl_passwd
smtp_sasl_security_options = noanonymous
EOF
        (
            umask 077
            printf '%s %s:%s\n' "$FORMATTED_RELAYHOST" "$UPSTREAM_AUTH_USER" "$UPSTREAM_AUTH_PASS" > /etc/postfix/sasl_passwd
            postmap "${DB_TYPE}:/etc/postfix/sasl_passwd"
            chmod 600 /etc/postfix/sasl_passwd*
            rm -f /etc/postfix/sasl_passwd
        )
    fi
fi

newaliases 2>/dev/null || true
postfix set-permissions 2>/dev/null || true

# Ensure spool directory exists with strict permissions (honor RELAY_SPOOL_DIR first)
SPOOL_DIR_VAL="${RELAY_SPOOL_DIR:-${SPOOL_DIR:-/var/spool/drop-relay}}"
mkdir -p "$SPOOL_DIR_VAL"
chmod 750 "$SPOOL_DIR_VAL"

# Re-assert permissions
chown root:nobody /etc/drop-relay/inbound.env /usr/local/bin/mail-ingest.sh
chmod 640 /etc/drop-relay/inbound.env
chmod 750 /usr/local/bin/mail-ingest.sh

# ── 8. Process Supervision ────────────────────────────────────────────────────
echo "[INFO] Starting OpenDKIM daemon..."
opendkim -x /etc/opendkim/opendkim.conf

echo "[INFO] Starting Postfix MTA master..."
postfix start

echo "[INFO] Starting drop-relay Ingestion & Buffer Daemon..."
/usr/local/bin/relay &
RELAY_PID=$!

# POSIX Signal Trap for Graceful Shutdown
shutdown_handler() {
    echo ""
    echo "[INFO] Received termination signal. Initiating graceful shutdown..."
    if kill -0 "$RELAY_PID" 2>/dev/null; then
        kill -TERM "$RELAY_PID"
        wait "$RELAY_PID" 2>/dev/null || true
    fi
    postfix stop 2>/dev/null || true
    pkill -TERM opendkim 2>/dev/null || true
    pkill -TERM syslogd 2>/dev/null || true
    echo "[INFO] All services stopped cleanly."
    exit 0
}

trap shutdown_handler SIGTERM SIGINT

# Keep entrypoint alive supervising background relay process
wait "$RELAY_PID"
