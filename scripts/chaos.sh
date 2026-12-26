#!/usr/bin/env bash
# Kill the notification consumer mid-flow, place orders, restart it, and show it catches up. Needs jq.
set -euo pipefail
BASE=${BASE:-http://localhost:8080}; N=${N:-10}
S=$(curl -sf $BASE/api/eval/setup -d "{\"store_id\":\"chaos\",\"product_id\":\"p1\",\"stock\":$N,\"users\":$N}")
docker compose kill notifier
since=$(date -u +%Y-%m-%dT%H:%M:%SZ)
for t in $(jq -r '.users[].token' <<<"$S"); do
  r=$(curl -sf $BASE/api/cart/reserve -H "Authorization: Bearer $t" -d '{"store_id":"chaos","product_id":"p1","qty":1}' | jq -r .reservation_id)
  curl -sf $BASE/api/checkout -H "Authorization: Bearer $t" -H "Idempotency-Key: $r" -d "{\"reservation_id\":\"$r\"}" >/dev/null
done
sleep 5; docker compose up -d notifier; sleep 40
echo "notifications delivered after restart: $(docker compose logs --since $since notifier | grep -c 'notification sent') (orders: $N)"
