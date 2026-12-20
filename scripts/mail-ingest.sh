#!/bin/bash
# ==============================================================================
# DROP-RELAY — INBOUND WEBHOOK PIPE BRIDGE
# ==============================================================================
# Invoked by Postfix pipe(8) transport for inbound emails on Port 25.
# Bridges incoming raw RFC 822 (.eml) payloads to client HTTP webhook.
# Exit codes adhere to <sysexits.h>:
#   0  = EX_OK (Delivered; Postfix discards spool entry)
#   67 = EX_NOUSER (Permanent 550 bounce; recipient not found)
#   75 = EX_TEMPFAIL (Temporary failure; Postfix retries with exponential backoff)

set -uo pipefail

SENDER="${1:-}"
RECIPIENT="${2:-}"

CONFIG_ENV="${DROP_RELAY_ENV:-/etc/drop-relay/inbound.env}"
if [[ -f "$CONFIG_ENV" ]]; then
    # shellcheck disable=SC1090,SC1091
    source "$CONFIG_ENV"
fi

# If inbound webhook is unconfigured, accept without forwarding
if [[ -z "${INBOUND_WEBHOOK_URL:-}" ]]; then
    cat > /dev/null || exit 75
    exit 0
fi

TMP_EML=$(mktemp /tmp/relay_inbound.XXXXXX.eml) || exit 75
trap 'rm -f "$TMP_EML"' EXIT

# Explicitly check cat exit status so /tmp ENOSPC returns EX_TEMPFAIL (75)
# instead of silent data loss (exit 0) or truncated HMAC delivery.
if ! cat > "$TMP_EML"; then
    exit 75
fi

if [[ ! -s "$TMP_EML" ]]; then
    exit 0
fi

# Calculate HMAC-SHA256 signature and fail closed (EX_TEMPFAIL) on OpenSSL errors
if ! SIG=$(openssl dgst -sha256 -hmac "${RELAY_INTEGRITY_SECRET:-}" -hex "$TMP_EML" | awk '{print $NF}') || [[ -z "$SIG" ]]; then
    exit 75
fi

# Dispatch to client webhook without duplicating "000" on transport failure
HTTP_CODE=$(curl -sS -o /dev/null -w "%{http_code}" \
    --connect-timeout 5 \
    --max-time 20 \
    -X POST "${INBOUND_WEBHOOK_URL}" \
    -H "Content-Type: message/rfc822" \
    -H "X-Relay-Signature: ${SIG}" \
    -H "X-Relay-Recipient: ${RECIPIENT}" \
    -H "X-Relay-Sender: ${SENDER}" \
    --data-binary "@${TMP_EML}" 2>/dev/null) || HTTP_CODE="000"

case "$HTTP_CODE" in
    200|201|202|204)
        exit 0
        ;;
    404)
        exit 67
        ;;
    *)
        exit 75
        ;;
esac
