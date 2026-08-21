#!/usr/bin/env bash
# Manual dedup smoke test against local stack.
# Usage:
#   export TOKEN='Bearer eyJ...'   # from auth login
#   ./scripts/test-offline-sync-dedup.sh
set -euo pipefail

BASE="${BASE_URL:-http://localhost/offline-service}"
AUTH_HEADER="${TOKEN:?Set TOKEN to a full Authorization header value, e.g. export TOKEN='Bearer ...'}"

REQ_ID="dedup-req-$(uuidgen | tr '[:upper:]' '[:lower:]')"
TXN_HH="dedup-txn-hh-$(uuidgen | tr '[:upper:]' '[:lower:]')"
MODIFIED="$(date -u +%Y-%m-%dT%H:%M:%S.000Z)"

payload() {
  local request_id="$1"
  local txn_id="$2"
  cat <<EOF
{
  "requestId": "${request_id}",
  "appVersionName": "dedup-test",
  "deviceId": "dedup-device",
  "households": [
    {
      "referenceId": "dedup-ref-1",
      "txnId": "${txn_id}",
      "name": "Dedup Test HH",
      "householdNo": "999001",
      "provenance": {
        "modifiedDate": "${MODIFIED}",
        "spiceUserId": 1,
        "organizationId": "1"
      }
    }
  ]
}
EOF
}

post_create() {
  local body="$1"
  curl -sS -w '\nHTTP %{http_code}\n' -X POST "${BASE}/offline-sync/create" \
    -H "Authorization: ${AUTH_HEADER#Authorization: }" \
    -H "Content-Type: application/json" \
    -H "Client: mobile" \
    -d "${body}"
}

echo "=== 1) First create (requestId=${REQ_ID}, txnId=${TXN_HH}) ==="
post_create "$(payload "${REQ_ID}" "${TXN_HH}")"

echo
echo "=== 2) Resend identical requestId+txnId (expect no-op / success, no new rows) ==="
post_create "$(payload "${REQ_ID}" "${TXN_HH}")"

echo
echo "=== 3) Same txnId, fresh requestId (expect item skipped) ==="
REQ_ID2="dedup-req-$(uuidgen | tr '[:upper:]' '[:lower:]')"
post_create "$(payload "${REQ_ID2}" "${TXN_HH}")"

echo
echo "=== 4) Legacy payload without txnId (expect insert OK) ==="
REQ_ID3="dedup-req-legacy-$(uuidgen | tr '[:upper:]' '[:lower:]')"
curl -sS -w '\nHTTP %{http_code}\n' -X POST "${BASE}/offline-sync/create" \
  -H "Authorization: ${AUTH_HEADER#Authorization: }" \
  -H "Content-Type: application/json" \
  -H "Client: mobile" \
  -d "{
    \"requestId\": \"${REQ_ID3}\",
    \"appVersionName\": \"dedup-test-legacy\",
    \"deviceId\": \"dedup-device\",
    \"households\": [{
      \"referenceId\": \"dedup-ref-legacy\",
      \"name\": \"Legacy HH\",
      \"householdNo\": \"999002\",
      \"provenance\": { \"modifiedDate\": \"${MODIFIED}\", \"spiceUserId\": 1, \"organizationId\": \"1\" }
    }]
  }"

echo
echo "Done. Check DB:"
echo "  docker exec user-service-mypostgres-1 psql -U postgres -d sl_spice -c \"SELECT id, request_id, txn_id, reference_id, type, status FROM offline_sync WHERE request_id LIKE 'dedup-req%' OR txn_id LIKE 'dedup-txn%' ORDER BY id;\""
echo "  docker logs user-service-offlineservice-1 2>&1 | grep DEDUP | tail -20"
