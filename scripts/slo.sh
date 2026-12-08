#!/usr/bin/env bash
# Verifies: R-PRF-01 — the reference deployment on 4 CPUs under 5,000 events/s: p99 < 50 ms, queryable < 5 s,
# nothing lost after 202. Needs bin/cairn (make build) and more than 4 CPUs: the load runs on the others.
# Fails if batched traffic misses a target; one event per request is reported only (see README).
# TLS=1 sends the load over HTTPS, using Caddy's local certificate authority.
# Set DOCKER="sudo docker" if your user cannot reach the daemon.
set -euo pipefail
cd "$(dirname "$0")/.."
(($(nproc) > 4)) || { echo "slo: needs more than 4 CPUs"; exit 1; }
[[ ${TLS:-} == 1 ]] && export CAIRN_DOMAIN=localhost
export POSTGRES_PASSWORD=slo CAIRN_LOCAL_PORT=18080 CAIRN_HTTP_PORT=18000 CAIRN_HTTPS_PORT=18443
token=slo-admin
export CAIRN_ADMIN_TOKEN_HASH=$(printf %s "$token" | sha256sum | cut -d' ' -f1)
read -ra docker <<<"${DOCKER:-docker}"
work=$(mktemp -d)
env | grep -E '^(POSTGRES_PASSWORD|CAIRN_)' >"$work/env"
printf 'services:\n' >"$work/pin.yml"
for s in postgres nats cairn caddy; do printf '  %s: {cpuset: "0-3"}\n' "$s" >>"$work/pin.yml"; done
compose() { "${docker[@]}" compose --env-file "$work/env" -f deploy/compose.yml -f "$work/pin.yml" -p cairn-slo "$@"; }
trap 'compose down -v >/dev/null 2>&1 || true; rm -rf "$work"' EXIT
base=http://127.0.0.1:18000
compose up -d --build --wait >/dev/null
if [[ ${TLS:-} == 1 ]]; then
  base=https://localhost:18443
  for _ in $(seq 30); do compose cp caddy:/data/caddy/pki/authorities/local/root.crt "$work/ca.crt" >/dev/null 2>&1 && break; sleep 1; done
  "${docker[@]}" run --rm -v "$work:/w" alpine chmod 644 /w/ca.crt
  # Read by curl and by the Go load generator respectively.
  export CURL_CA_BUNDLE="$work/ca.crt" SSL_CERT_FILE="$work/ca.crt"
fi

admin=http://127.0.0.1:18080/admin/v1/orgs/default
post() { curl -fsS -H "Authorization: Bearer $token" -d "$2" "$1"; }
post $admin/apps '{"slug":"shop"}' >/dev/null
key=$(post $admin/apps/shop/keys '{"env":"prod","kind":"secret"}' | sed 's/.*"key":"\([^"]*\)".*/\1/')
post $admin/events '{"app":"shop","code":"sales.order.placed","schema":{"type":"object"}}' >/dev/null
post $admin/events/sales.order.placed/status '{"app":"shop","status":"active"}' >/dev/null
sleep 2
q() { compose exec -T postgres psql -U cairn -d cairn -tAc "$1"; }
stored() { q "SELECT count(*) FROM events.events WHERE event_code='sales.order.placed'"; }

total=0 failed=0
for batch in 100 10 1; do
  CAIRN_BENCH_KEY=$key taskset -c "4-$(($(nproc) - 1))" bin/cairn bench --url=$base \
    --rate=5000 --batch=$batch --duration=60s sales.order.placed >"$work/bench" &
  pid=$!
  sleep 30
  id=$(cat /proc/sys/kernel/random/uuid)
  curl -fsS -H "Authorization: Bearer $key" -d "{\"code\":\"sales.order.placed\",\"event_id\":\"$id\"}" $base/v1/events >/dev/null
  start=$(date +%s%N)
  until [[ $(q "SELECT count(*) FROM events.events WHERE event_id='$id'") == 1 ]]; do
    (($(date +%s%N) - start < 120000000000)) || break
    sleep 0.1
  done
  queryable=$((($(date +%s%N) - start) / 1000000))
  wait $pid
  result=$(cat "$work/bench")
  total=$((total + $(sed 's/.* accepted=\([0-9]*\).*/\1/' "$work/bench") + 1))
  for _ in $(seq 300); do (($(stored) >= total)) && break; sleep 1; done
  lost=$((total - $(stored)))
  rate=$(sed 's/.*accepted\/s=\([0-9]*\).*/\1/' "$work/bench")
  p99=$(sed 's/.*p99=\([0-9.]*\)ms.*/\1/;t;s/.*/9999/' "$work/bench")
  verdict=ok
  if ((rate < 4900 || queryable >= 5000 || lost != 0)) || ! awk -v p="$p99" 'BEGIN{exit !(p<50)}'; then
    verdict=MISSED
    ((batch == 1)) || failed=1
  fi
  echo "batch=$batch $result queryable_ms=$queryable lost=$lost $verdict"
done
exit $failed
