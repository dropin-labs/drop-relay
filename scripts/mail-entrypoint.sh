#!/bin/bash
# ==============================================================================
# DROP-RELAY — CONTAINER SUPERVISION & RUNTIME ENTRYPOINT
# ==============================================================================
set -euo pipefail

# Direct sub-command passthrough (e.g. 'generate-dkim', 'export-env', 'version', or shell execution)
if [[ $# -gt 0 && "$1" != "serve" ]]; then
    if [[ "$1" == "generate-dkim" || "$1" == "export-env" || "$1" == "version" ]]; then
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

# ── 1. Hydrate Docker Secrets First (Secrets & Env override YAML) ─────────────
if [[ -z "${SMTP_PASS:-}" ]] && [[ -f "/run/secrets/smtp_pass" ]]; then
    SMTP_PASS=$(tr -d '\n\r' < /run/secrets/smtp_pass)
    export SMTP_PASS
fi
if [[ -z "${RELAY_INTEGRITY_SECRET:-}" ]] && [[ -f "/run/secrets/relay_integrity_secret" ]]; then
    RELAY_INTEGRITY_SECRET=$(tr -d '\n\r' < /run/secrets/relay_integrity_secret)
    export RELAY_INTEGRITY_SECRET
fi
if [[ -z "${RELAY_API_KEY:-}" ]] && [[ -f "/run/secrets/relay_api_key" ]]; then
    RELAY_API_KEY=$(tr -d '\n\r' < /run/secrets/relay_api_key)
    export RELAY_API_KEY
fi

# ── 2. Unified Configuration Hydration & Fail-Fast Validation (YAML + Env) ────
if [[ -z "${RELAY_CONFIG:-}" ]]; then
    if [[ -f "/etc/drop-relay/config.yaml" ]]; then
        RELAY_CONFIG="/etc/drop-relay/config.yaml"
    elif [[ -f "config/config.yaml" ]]; then
        RELAY_CONFIG="config/config.yaml"
    fi
fi

EXPORT_ARGS=(-default-readyz-check-daemons)
if [[ -n "${RELAY_CONFIG:-}" ]]; then
    echo "[INFO] Loading unified configuration from ${RELAY_CONFIG} (env overrides YAML)..."
    EXPORT_ARGS+=(-config "$RELAY_CONFIG")
fi
# Capture stdout before eval so set -e aborts immediately on invalid config/YAML.
EXPORTED_ENV=$(/usr/local/bin/relay export-env "${EXPORT_ARGS[@]}")
eval "$EXPORTED_ENV"
unset EXPORTED_ENV

# Persist resolved HTTP port so Docker HEALTHCHECK probes the active listener even when set via YAML.
printf '%s\n' "${RELAY_PORT_HTTP:-8080}" > /run/drop-relay.port
chmod 644 /run/drop-relay.port

# Postfix-specific tuning variables (not owned by Go config.Config)
export SMTP_TLS_LOGLEVEL="${SMTP_TLS_LOGLEVEL:-1}"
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
mech_list: PLAIN LOGIN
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

# Initialize tables (keep TrustedHosts strictly loopback by default so RFC 1918
# bridge containers cannot forge & DKIM-sign spoofed internal mail on Port 25;
# SASL-authenticated :587 clients are signed automatically via milter auth macros).
true > /etc/opendkim/KeyTable
true > /etc/opendkim/SigningTable
cat > /etc/opendkim/TrustedHosts <<EOF
127.0.0.1
::1
localhost
EOF

if [[ -n "${OPENDKIM_EXTRA_TRUSTED_HOSTS:-}" ]]; then
    for EXTRA_HOST in ${OPENDKIM_EXTRA_TRUSTED_HOSTS//,/ }; do
        [[ -n "$EXTRA_HOST" ]] && echo "$EXTRA_HOST" >> /etc/opendkim/TrustedHosts
    done
fi

# Unambiguous multi-tenant DKIM key filename parser:
#   1. <selector>._domainkey.<domain>.private  -> selector=<selector>, domain=<domain>
#   2. <domain>--<selector>.private            -> domain=<domain>, selector=<selector>
#   3. <domain>.private (contains '.')         -> domain=<domain>, selector=$DKIM_SELECTOR
#      (safely handles multi-level TLDs like example.co.uk and subdomains like app.example.rw)
#   4. <selector>.private (no '.')             -> selector=<selector>, domain=$RELAY_DOMAIN
parse_dkim_key_filename() {
    local fname="$1"
    local default_sel="$2"
    local default_dom="$3"

    if [[ "$fname" == *"._domainkey."* ]]; then
        CUR_SEL="${fname%%._domainkey.*}"
        CUR_DOM="${fname#*._domainkey.}"
    elif [[ "$fname" == *"."*"--"* && "${fname##*--}" != *"."* ]]; then
        CUR_DOM="${fname%--*}"
        CUR_SEL="${fname##*--}"
    elif [[ "$fname" == *"."* ]]; then
        CUR_SEL="$default_sel"
        CUR_DOM="$fname"
    else
        CUR_SEL="$fname"
        CUR_DOM="$default_dom"
    fi
}

# Multi-tenant scanner: inspect both /etc/opendkim/keys and /etc/relay/dkim.
# Keys are staged into the internal runtime directory so ownership (opendkim:opendkim)
# and permissions (0400) are enforced without modifying mounted host directories.
REGISTERED_DOMAINS=""
for KEY_PATH in /etc/opendkim/keys/*.private /etc/relay/dkim/*.private; do
    [[ -f "$KEY_PATH" ]] || continue

    FILENAME=$(basename "$KEY_PATH" .private)
    CUR_SEL="$DKIM_SELECTOR"
    CUR_DOM="$RELAY_DOMAIN"
    parse_dkim_key_filename "$FILENAME" "$DKIM_SELECTOR" "$RELAY_DOMAIN"

    if [[ -z "$CUR_SEL" || -z "$CUR_DOM" ]]; then
        echo "[WARN] Skipping malformed DKIM key filename: ${KEY_PATH}"
        continue
    fi

    RUNTIME_KEY="$RUNTIME_KEYS_DIR/${CUR_SEL}._domainkey.${CUR_DOM}.private"
    cp "$KEY_PATH" "$RUNTIME_KEY"
    chown opendkim:opendkim "$RUNTIME_KEY"
    chmod 400 "$RUNTIME_KEY"

    RECORD_TAG="${CUR_SEL}._domainkey.${CUR_DOM}"
    echo "${RECORD_TAG} ${CUR_DOM}:${CUR_SEL}:${RUNTIME_KEY}" >> /etc/opendkim/KeyTable
    echo "*@${CUR_DOM} ${RECORD_TAG}" >> /etc/opendkim/SigningTable
    echo "*@*.${CUR_DOM} ${RECORD_TAG}" >> /etc/opendkim/SigningTable

    REGISTERED_DOMAINS="${REGISTERED_DOMAINS} ${CUR_DOM}(${CUR_SEL})"
done

# If no keys were found in mounted paths, generate ephemeral fallback key
PRIMARY_RUNTIME_KEY="$RUNTIME_KEYS_DIR/${DKIM_SELECTOR}._domainkey.${RELAY_DOMAIN}.private"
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

# Enforce secure permissions ONLY on container-owned runtime & table files
# (never chmod/chown mounted host key directories /etc/opendkim/keys or /etc/relay/dkim).
chown -R opendkim:opendkim /var/run/opendkim
chown opendkim:opendkim /etc/opendkim/KeyTable /etc/opendkim/SigningTable /etc/opendkim/TrustedHosts /etc/opendkim/opendkim.conf
chmod 640 /etc/opendkim/KeyTable /etc/opendkim/SigningTable /etc/opendkim/TrustedHosts /etc/opendkim/opendkim.conf

# ── 6. Inbound Webhook Configuration (shell-safe quoting) ─────────────────────
mkdir -p /etc/drop-relay
{
    printf 'INBOUND_WEBHOOK_URL=%q\n' "${INBOUND_WEBHOOK_URL:-}"
    printf 'RELAY_INTEGRITY_SECRET=%q\n' "${RELAY_INTEGRITY_SECRET}"
} > /etc/drop-relay/inbound.env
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

# Ensure spool directory exists and is owned by non-root user 'relay'
# (handles seamless upgrades from pre-v0.2.1 root-owned persistent volumes).
SPOOL_DIR_VAL="${RELAY_SPOOL_DIR:-${SPOOL_DIR:-/var/spool/drop-relay}}"
mkdir -p "$SPOOL_DIR_VAL"
chown -R -h relay:relay "$SPOOL_DIR_VAL"
chmod 750 "$SPOOL_DIR_VAL"

if [[ "${RELAY_PORT_HTTP:-8080}" -lt 1024 ]]; then
    echo "[WARN] RELAY_PORT_HTTP=${RELAY_PORT_HTTP} is < 1024; non-root user 'relay' (UID 10001) cannot bind privileged ports."
fi

# Re-assert permissions
chown root:nobody /etc/drop-relay/inbound.env /usr/local/bin/mail-ingest.sh
chmod 640 /etc/drop-relay/inbound.env
chmod 750 /usr/local/bin/mail-ingest.sh

# ── 8. Process Supervision ────────────────────────────────────────────────────
echo "[INFO] Starting OpenDKIM daemon..."
opendkim -x /etc/opendkim/opendkim.conf -P /var/run/opendkim/opendkim.pid

echo "[INFO] Starting Postfix MTA master..."
postfix start

echo "[INFO] Starting drop-relay Ingestion & Buffer Daemon as non-root user 'relay'..."
env -u UPSTREAM_AUTH_USER -u UPSTREAM_AUTH_PASS \
    su-exec relay:relay /usr/local/bin/relay -no-config-file &
RELAY_PID=$!

SHUTTING_DOWN=0
SLEEP_PID=""

# POSIX Signal Trap & Supervised Shutdown Handler
shutdown_handler() {
    local exit_code="${1:-0}"
    if [[ "$SHUTTING_DOWN" -eq 1 ]]; then
        return
    fi
    SHUTTING_DOWN=1

    if [[ -n "$SLEEP_PID" ]] && kill -0 "$SLEEP_PID" 2>/dev/null; then
        kill "$SLEEP_PID" 2>/dev/null || true
    fi

    echo ""
    echo "[INFO] Initiating graceful shutdown (exit_code=${exit_code})..."
    if [[ -n "${RELAY_PID:-}" ]] && kill -0 "$RELAY_PID" 2>/dev/null; then
        kill -TERM "$RELAY_PID" 2>/dev/null || true
        wait "$RELAY_PID" 2>/dev/null || true
    fi
    postfix stop 2>/dev/null || true
    if [[ -f /var/run/opendkim/opendkim.pid ]]; then
        kill -TERM "$(cat /var/run/opendkim/opendkim.pid)" 2>/dev/null || true
    fi
    pkill -TERM opendkim 2>/dev/null || true
    pkill -TERM syslogd 2>/dev/null || true
    echo "[INFO] All services stopped cleanly."
    exit "$exit_code"
}

trap 'shutdown_handler 0' SIGTERM SIGINT

# Check Postfix master liveness directly via PID file + /proc/<pid>/status (with pidof fallback)
# rather than invoking `postfix status` every 2s, which calls postlog and floods syslog with
# "the Postfix mail system is running" (~43,200 lines/day), rotating out real mail logs.
_pid_is_live_master() {
    local p="$1"
    local line="" name="" state=""
    [[ -n "$p" && -r "/proc/${p}/status" ]] || return 1
    while IFS= read -r line; do
        case "$line" in
            Name:*)  name="${line#Name:}" ; name="${name//[[:space:]]/}" ;;
            State:*) state="${line#State:}" ; state="${state#"${state%%[![:space:]]*}"}" ;;
        esac
        [[ -n "$name" && -n "$state" ]] && break
    done < "/proc/${p}/status" 2>/dev/null || return 1
    [[ "$name" == "master" && "$state" != Z* && "$state" != X* ]]
}

postfix_master_alive() {
    local mpid="" p=""
    if [[ -r /var/spool/postfix/pid/master.pid ]]; then
        read -r mpid < /var/spool/postfix/pid/master.pid || true
    fi
    if _pid_is_live_master "$mpid"; then
        return 0
    fi
    for p in $(pidof master 2>/dev/null || true); do
        if _pid_is_live_master "$p"; then
            return 0
        fi
    done
    return 1
}

# Supervise all critical daemons (relay, Postfix master, and OpenDKIM).
# If any critical service dies unexpectedly, cleanly stop survivors and exit non-zero so the container restarts.
while true; do
    if ! kill -0 "$RELAY_PID" 2>/dev/null; then
        wait "$RELAY_PID" 2>/dev/null || true
        echo "[FATAL] drop-relay Go daemon exited unexpectedly. Stopping container services..."
        shutdown_handler 1
    fi
    if ! postfix_master_alive; then
        echo "[FATAL] Postfix master daemon is not running. Stopping container services..."
        shutdown_handler 1
    fi
    if ! pidof opendkim >/dev/null 2>&1; then
        echo "[FATAL] OpenDKIM daemon is not running. Stopping container services..."
        shutdown_handler 1
    fi
    sleep 2 &
    SLEEP_PID=$!
    wait "$SLEEP_PID" 2>/dev/null || true
    SLEEP_PID=""
done
