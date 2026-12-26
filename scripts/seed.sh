#!/usr/bin/env bash
# 500 stores x 20 products x 5 units = 50,000 units. Needs EVAL_ENABLED=true. Resets stock.
BASE=${BASE:-http://localhost:8080}
for s in $(seq 1 500); do for p in $(seq 1 20); do echo "$s $p"; done; done |
  xargs -n2 -P16 sh -c 'curl -sf -o /dev/null "$0/api/eval/setup" -d "{\"store_id\":\"store-$1\",\"product_id\":\"hot-$2\",\"stock\":5,\"users\":0}"' "$BASE"
