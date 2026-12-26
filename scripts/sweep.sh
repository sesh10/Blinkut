#!/usr/bin/env bash
# Compare RESERVE_PER_SKU settings on your machine. Needs k6, jq, and the stack running (docker compose up -d).
# Usage: ./scripts/sweep.sh "0 1 2 4 8"      (0 = no limit)
BASE=${BASE:-http://localhost:8080}; RPS=${RPS:-1000}
printf '%-12s %-12s %-10s %-10s %s\n' PER_SKU reserves/s p95_ms p99_ms oversell
for n in ${1:-0 1 2 4 8}; do
  RESERVE_PER_SKU=$n docker compose up -d --no-deps --force-recreate inventory >/dev/null 2>&1
  sleep 4
  k6 run --quiet -e BASE=$BASE -e RPS=$RPS -e STOCK=20000 -e HOLD=20s --summary-trend-stats="avg,med,p(90),p(95),p(99)" --summary-export=/tmp/sweep.json loadtest/flashsale.js >/dev/null 2>&1
  jq -r --arg n "$n" '[$n, (.metrics.reservations_ok.rate*100|round/100), (.metrics.http_req_duration["p(95)"]|round), (.metrics.http_req_duration["p(99)"]|round), .metrics.oversell_units.count] | @tsv' /tmp/sweep.json
done
