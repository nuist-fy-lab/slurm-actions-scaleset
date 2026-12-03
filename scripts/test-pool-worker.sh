#!/usr/bin/env bash
# GitHub-hosted CI integration check; no Slurm allocation is submitted.
set -euo pipefail
root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp="$(mktemp -d)"
worker_pid=''
cleanup() {
  if [[ -n "$worker_pid" ]]; then
    kill -TERM "$worker_pid" 2>/dev/null || true
    wait "$worker_pid" 2>/dev/null || true
  fi
  rm -rf "$tmp"
}
trap cleanup EXIT
mkdir -p "$tmp/bin" "$tmp/pool/requests" "$tmp/state/jit"
printf 'archive' >"$tmp/runner.tar.gz"
cat >"$tmp/bin/squeue" <<'SCRIPT'
#!/bin/sh
echo 'UNLIMITED'
SCRIPT
cat >"$tmp/bin/runner" <<'SCRIPT'
#!/bin/sh
name=''
while [ "$#" -gt 0 ]; do
  case "$1" in
    --runner-name) name="$2"; shift 2 ;;
    *) shift ;;
  esac
done
printf '%s\n' "$name" >>"$TEST_RUNNER_LOG"
SCRIPT
chmod 700 "$tmp/bin/squeue" "$tmp/bin/runner"
export PATH="$tmp/bin:$PATH" TEST_RUNNER_LOG="$tmp/runner.log" SLURM_JOB_ID=123
bash "$root/scripts/pool-worker.sh" \
  --pool-dir "$tmp/pool" --runner-script "$tmp/bin/runner" \
  --idle-seconds 4 \
  --runner-archive "$tmp/runner.tar.gz" --state-dir "$tmp/state" \
  >"$tmp/pool.log" 2>&1 &
worker_pid=$!

for name in c2ln1-aaaaaaaa c2ln1-bbbbbbbb; do
  : >"$tmp/pool/requests/$name.req"
  completed=false
  for _ in $(seq 1 80); do
    if grep -qx "$name" "$tmp/runner.log" 2>/dev/null; then
      completed=true
      break
    fi
    sleep .1
  done
  if [[ "$completed" != true ]]; then
    cat "$tmp/pool.log"
    echo "pool never completed $name" >&2
    exit 1
  fi
done

[[ "$(wc -l <"$tmp/runner.log")" == 2 ]]
sleep 2
kill -0 "$worker_pid"
for _ in $(seq 1 70); do
  if ! kill -0 "$worker_pid" 2>/dev/null; then break; fi
  sleep .1
done
if kill -0 "$worker_pid" 2>/dev/null; then
  echo 'idle pool never released its allocation' >&2
  exit 1
fi
wait "$worker_pid"
worker_pid=''
grep -q 'idle lease expired' "$tmp/pool.log"
echo 'two CI jobs shared an allocation and idle expiry released it'

mkdir -p "$tmp/slot-2"
printf '48\n' >"$tmp/slot-2/idle-hours"
cat >"$tmp/bin/date" <<'SCRIPT'
#!/bin/sh
case "$1" in
  +%s) cat "$TEST_CLOCK" ;;
  *) exec /bin/date "$@" ;;
esac
SCRIPT
chmod 700 "$tmp/bin/date"
export TEST_CLOCK="$tmp/clock"
printf '1000\n' >"$TEST_CLOCK"
bash "$root/scripts/pool-worker.sh" \
  --pool-dir "$tmp/slot-2" --runner-script "$tmp/bin/runner" \
  --idle-seconds 259200 \
  --runner-archive "$tmp/runner.tar.gz" --state-dir "$tmp/state" \
  >"$tmp/slot-2.log" 2>&1 &
worker_pid=$!

for _ in $(seq 1 40); do
  if grep -q 'idle_seconds=172800' "$tmp/slot-2.log"; then break; fi
  sleep .1
done
grep -q 'idle_seconds=172800' "$tmp/slot-2.log"
kill -0 "$worker_pid"
printf '173800\n' >"$TEST_CLOCK.next"
mv -- "$TEST_CLOCK.next" "$TEST_CLOCK"
for _ in $(seq 1 40); do
  if ! kill -0 "$worker_pid" 2>/dev/null; then break; fi
  sleep .1
done
if kill -0 "$worker_pid" 2>/dev/null; then
  echo 'slot-specific idle lease did not expire' >&2
  exit 1
fi
wait "$worker_pid"
worker_pid=''
grep -q 'idle lease expired after 172800s' "$tmp/slot-2.log"
echo 'slot-specific idle lease overrides the pool default'
