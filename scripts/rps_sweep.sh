#!/usr/bin/env bash
# Latency and throughput against offered load. Needs k6, jq and the stack running.
# Usage: ./scripts/rps_sweep.sh "200 400 600 800 1000"
BASE=${BASE:-http://localhost:8080}
printf '%-8s %-12s %-9s %-9s %-9s %s\n' RPS reserves/s p50_ms p95_ms p99_ms oversell
for r in ${1:-200 400 600 800 1000}; do
  k6 run --quiet -e BASE=$BASE -e RPS=$r -e STOCK=20000 -e HOLD=20s -e P95_MS=100000 \
    --summary-trend-stats="avg,med,p(90),p(95),p(99)" --summary-export=/tmp/rps.json loadtest/flashsale.js >/dev/null 2>&1
  jq -r --arg r "$r" '[$r, (.metrics.reservations_ok.rate*100|round/100), (.metrics.http_req_duration.med|round), (.metrics.http_req_duration["p(95)"]|round), (.metrics.http_req_duration["p(99)"]|round), .metrics.oversell_units.count] | @tsv' /tmp/rps.json
done
