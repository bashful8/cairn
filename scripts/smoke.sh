#!/usr/bin/env bash
# Verifies: R-DX-01 — the reference deployment starts with one compose file and stores an event.
# Set DOCKER="sudo docker" if your user cannot reach the daemon.
set -euo pipefail
cd "$(dirname "$0")/.."
export POSTGRES_PASSWORD=smoke CAIRN_LOCAL_PORT=18080 CAIRN_HTTP_PORT=18000 CAIRN_HTTPS_PORT=18443
token=smoke-admin
export CAIRN_ADMIN_TOKEN_HASH=$(printf %s "$token" | sha256sum | cut -d' ' -f1)
read -ra docker <<<"${DOCKER:-docker}"
# sudo drops the environment, so pass it through an env file.
envfile=$(mktemp)
env | grep -E '^(POSTGRES_PASSWORD|CAIRN_)' >"$envfile"
compose() { "${docker[@]}" compose --env-file "$envfile" -f deploy/compose.yml -p cairn-smoke "$@"; }
cleanup() { compose down -v >/dev/null 2>&1 || true; rm -f "$envfile"; }
trap cleanup EXIT

compose up -d --build --wait
admin=http://127.0.0.1:18080/admin/v1/orgs/default
public=http://127.0.0.1:18000
auth=(-H "Authorization: Bearer $token")
post() { curl -fsS "${auth[@]}" -d "$2" "$1"; }

post $admin/apps '{"slug":"shop"}' >/dev/null
key=$(post $admin/apps/shop/keys '{"env":"prod","kind":"secret"}' | sed 's/.*"key":"\([^"]*\)".*/\1/')
post $admin/events '{"app":"shop","code":"sales.order.placed","schema":{"type":"object"}}' >/dev/null
post $admin/events/sales.order.placed/status '{"app":"shop","status":"active"}' >/dev/null
sleep 1
curl -fsS -H "Authorization: Bearer $key" -d '{"code":"sales.order.placed"}' $public/v1/events | grep -q '"accepted":1'
[[ $(curl -s -o /dev/null -w '%{http_code}' "${auth[@]}" $public/admin/v1/orgs/default/events) == 404 ]]
for _ in $(seq 30); do
  n=$(compose exec -T postgres psql -U cairn -d cairn -tAc "SELECT count(*) FROM events.events WHERE event_code='sales.order.placed'")
  [[ $n == 1 ]] && { echo "smoke: ok"; exit 0; }
  sleep 1
done
echo "smoke: event never stored"; compose logs cairn; exit 1
