#!/usr/bin/env bash

set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
cd "$ROOT"

if [[ ! -f load-test/users.json ]]; then
  echo "load-test/users.json is missing: run make seed first" >&2
  exit 1
fi

NS=chirp
restore_ip_limit() {
  kubectl -n "$NS" set env deploy/gateway RATE_IP_PER_SEC- RATE_IP_BURST- RATE_AUTH_IP_PER_SEC- RATE_AUTH_IP_BURST- >/dev/null
}
trap restore_ip_limit EXIT

# k6 from one IP would otherwise hit RATE_IP_* and RATE_AUTH_IP_*.
# Defaults in .env.example stay 500/1000 and 5/20.
kubectl -n "$NS" set env deploy/gateway \
  RATE_IP_PER_SEC=100000 RATE_IP_BURST=200000 \
  RATE_AUTH_IP_PER_SEC=10000 RATE_AUTH_IP_BURST=20000 >/dev/null
kubectl -n "$NS" rollout status deploy/gateway --timeout=120s

# Drop home-timeline caches so the cold_home scenario starts empty.
for n in 0 1 2 3 4 5; do
  kubectl -n "$NS" exec "redis-$n" -- sh -c 'redis-cli --scan --pattern "htl:*" | while read -r k; do redis-cli DEL "$k" >/dev/null; done'
done

k6 run load-test/timeline.ts "$@"
