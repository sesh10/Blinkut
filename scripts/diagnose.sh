#!/usr/bin/env bash
# Run from the repo root in a SECOND terminal, about 15 s after `k6 run` starts (k6 lasts 60 s). Needs jq.
# Before the k6 run:  truncate -s 0 logs/*.log
PROM=${PROM:-http://localhost:9090}
echo "== 1. Postgres: what active sessions wait on (30 samples; 'running' means on CPU)"
for _ in $(seq 1 30); do
  docker compose exec -T postgres psql -U postgres -d blinkut -Atc \
    "select coalesce(wait_event_type||':'||wait_event,'running'), count(*) from pg_stat_activity
     where datname='blinkut' and state='active' and pid<>pg_backend_pid() group by 1"
  sleep 0.5
done | awk -F'|' '{a[$1]+=$2} END{for(k in a) print a[k], k}' | sort -rn | head -8
echo; echo "== 2. CPU per container"
docker stats --no-stream --format 'table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}'
echo; echo "== 3. p95 seconds by service and route (last minute): which hop is slow?"
curl -s "$PROM/api/v1/query" --data-urlencode \
  'query=histogram_quantile(0.95, sum by (le,service,route) (rate(http_request_duration_seconds_bucket[1m])))' |
  jq -r '.data.result[] | select(.value[1]!="NaN") | "\(.value[1][0:6])\t\(.metric.service)\t\(.metric.route)"' | sort -rn | head -10
echo; echo "== 4. requests per second by service, route and status"
curl -s "$PROM/api/v1/query" --data-urlencode \
  'query=sum by (service,route,status) (rate(http_requests_total[1m]))' |
  jq -r '.data.result[] | select((.value[1]|tonumber) > 1) | "\(.value[1][0:6])\t\(.metric.service)\t\(.metric.route)\t\(.metric.status)"' | sort -rn | head -14
echo; echo "== 5. gateway reserve outcomes (whole log)"
jq -r 'select(.route=="POST /api/cart/reserve") | "\(.status) \(.err)"' logs/gateway.log | sort | uniq -c | sort -rn | head -6
echo; echo "== 6. saga step failures (whole log)"
jq -r 'select(.msg=="saga step failed") | .err' logs/checkout.log 2>/dev/null | cut -c1-90 | sort | uniq -c | sort -rn | head -5
