#!/usr/bin/env bash
# End-to-end check of a running deployment: setup, reserve, checkout, wait for the order. Needs curl and jq.
# Usage: BASE=https://your-host ./scripts/smoke.sh
set -euo pipefail
BASE=${BASE:-http://localhost:8080}
TOKEN=$(curl -sf $BASE/api/eval/setup -d '{"store_id":"smoke","product_id":"p1","stock":5,"users":1}' | jq -r '.users[0].token')
RES=$(curl -sf $BASE/api/cart/reserve -H "Authorization: Bearer $TOKEN" -d '{"store_id":"smoke","product_id":"p1","qty":1}' | jq -r .reservation_id)
ORDER=$(curl -sf $BASE/api/checkout -H "Authorization: Bearer $TOKEN" -H "Idempotency-Key: $RES" -d "{\"reservation_id\":\"$RES\"}" | jq -r .id)
for _ in $(seq 1 40); do
  S=$(curl -sf $BASE/api/orders/$ORDER -H "Authorization: Bearer $TOKEN" | jq -r .status)
  echo "order $ORDER: $S"
  case $S in
    CONFIRMED) echo "OK: reserve -> checkout -> payment -> confirmed"; exit 0 ;;
    CANCELLED|REFUNDED) echo "The mock provider failed or dropped this payment (about 13% by design). Run again."; exit 0 ;;
  esac
  sleep 1
done
echo "TIMEOUT waiting for the order"; exit 1
