#!/usr/bin/env bash
# Sample cluster resource use, Redis, Postgres, and stream lag. Printed as text.
set -euo pipefail

NS=chirp

echo "== time $(date -u +%H:%M:%S) =="

echo "-- cgroup cpu/memory --"
for d in gateway auth users tweets timeline fanout-worker; do
  pod=$(kubectl -n "$NS" get pod -l "app=$d" -o jsonpath='{.items[0].metadata.name}')
  cpu=$(kubectl -n "$NS" exec "$pod" -- cat /sys/fs/cgroup/cpu.stat 2>/dev/null | awk '/usage_usec/{print $2}')
  mem=$(kubectl -n "$NS" exec "$pod" -- cat /sys/fs/cgroup/memory.current 2>/dev/null || echo "?")
  echo "$d cpu_usec=$cpu mem_bytes=$mem"
done
for n in 0 1 2; do
  mem=$(kubectl -n "$NS" exec "redis-$n" -- cat /sys/fs/cgroup/memory.current 2>/dev/null || echo "?")
  echo "redis-$n mem_bytes=$mem"
done
for p in postgres-0 postgres-replica-0; do
  mem=$(kubectl -n "$NS" exec "$p" -- cat /sys/fs/cgroup/memory.current 2>/dev/null || echo "?")
  echo "$p mem_bytes=$mem"
done

echo "-- postgres --"
kubectl -n "$NS" exec statefulset/postgres -- psql -U postgres -d chirp -c \
  "SELECT numbackends, xact_commit, xact_rollback, blks_read, blks_hit, tup_returned, tup_fetched, tup_inserted, tup_updated FROM pg_stat_database WHERE datname='chirp';"
kubectl -n "$NS" exec statefulset/postgres -- psql -U postgres -d chirp -c \
  "SELECT state, count(*) FROM pg_stat_activity WHERE datname='chirp' GROUP BY 1;"
kubectl -n "$NS" exec statefulset/postgres-replica -- psql -U postgres -d chirp -c \
  "SELECT pg_last_wal_replay_lsn() AS replay, now() - pg_last_xact_replay_timestamp() AS lag;"
kubectl -n "$NS" exec statefulset/postgres -- psql -U postgres -d chirp -c \
  "SELECT pg_current_wal_lsn() AS primary_lsn;"

echo "-- redis --"
for n in 0 1 2; do
  echo "redis-$n"
  kubectl -n "$NS" exec "redis-$n" -- redis-cli INFO stats | grep -E 'instantaneous_ops_per_sec|total_commands_processed|keyspace_hits|keyspace_misses'
  kubectl -n "$NS" exec "redis-$n" -- redis-cli INFO memory | grep -E '^used_memory:|^used_memory_human:'
  kubectl -n "$NS" exec "redis-$n" -- redis-cli INFO cpu | grep -E 'used_cpu_sys:|used_cpu_user:'
done

echo "-- streams --"
for spec in "1 tweet.events" "0 graph.events"; do
  n=${spec%% *}
  stream=${spec#* }
  echo "$stream"
  kubectl -n "$NS" exec "redis-$n" -- redis-cli XINFO GROUPS "$stream" || true
  kubectl -n "$NS" exec "redis-$n" -- redis-cli XLEN "$stream" || true
done

echo "-- docker --"
docker stats --no-stream --format '{{.Name}} cpu={{.CPUPerc}} mem={{.MemUsage}}' | grep chirp || true
