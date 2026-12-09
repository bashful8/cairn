#!/usr/bin/env bash
# Verifies: R-SDK-01 end to end — each SDK's sample app sends to the reference deployment and its events are stored.
# Needs Docker and Node 22.18+; Kotlin and Swift run in containers (host network).
# Set DOCKER="sudo docker" if your user cannot reach the daemon.
set -euo pipefail
cd "$(dirname "$0")/.."
export POSTGRES_PASSWORD=examples CAIRN_LOCAL_PORT=18080 CAIRN_HTTP_PORT=18000 CAIRN_HTTPS_PORT=18443
token=examples-admin
export CAIRN_ADMIN_TOKEN_HASH=$(printf %s "$token" | sha256sum | cut -d' ' -f1)
read -ra docker <<<"${DOCKER:-docker}"
work=$(mktemp -d)
env | grep -E '^(POSTGRES_PASSWORD|CAIRN_)' >"$work/env"
compose() { "${docker[@]}" compose --env-file "$work/env" -f deploy/compose.yml -p cairn-examples "$@"; }
# Containers build in a copy, so nothing they write lands in the repository.
cleanup() {
  compose down -v >/dev/null 2>&1 || true
  "${docker[@]}" run --rm -v "$work:/w" alpine sh -c 'rm -rf /w/src' >/dev/null 2>&1 || true
  rm -rf "$work"
}
trap cleanup EXIT
mkdir "$work/src"
cp -r sdk examples "$work/src/"
compose up -d --build --wait >/dev/null

admin=http://127.0.0.1:18080/admin/v1/orgs/default
post() { curl -fsS -H "Authorization: Bearer $token" -d "$2" "$1"; }
post $admin/apps '{"slug":"shop"}' >/dev/null
# A public key and a public event, as an app on a user's device would use.
key=$(post $admin/apps/shop/keys '{"env":"prod","kind":"public"}' | sed 's/.*"key":"\([^"]*\)".*/\1/')
post $admin/events '{"app":"shop","code":"sales.order.placed","public":true,
  "schema":{"type":"object","properties":{"total":{"type":"number"}},"required":["total"]}}' >/dev/null
post $admin/events/sales.order.placed/status '{"app":"shop","status":"active"}' >/dev/null
sleep 2
export CAIRN_URL=http://127.0.0.1:18000 CAIRN_KEY=$key

node examples/typescript.ts
run() { "${docker[@]}" run --rm --network host -e CAIRN_URL -e CAIRN_KEY -v "$work/src:/src" "$@"; }
run -w /src/examples/kotlin gradle:8.14-jdk21 gradle run --quiet --console=plain
run -w /src/examples/swift-app swift:6.0 swift run --quiet Example

q() { compose exec -T postgres psql -U cairn -d cairn -tAc "$1"; }
want='kotlin=3:60,swift=3:60,typescript=3:60'
for _ in $(seq 30); do
  got=$(q "SELECT string_agg(v||'='||n||':'||s, ',' ORDER BY v) FROM (SELECT app_version v, count(*) n,
    sum((payload->>'total')::numeric) s FROM events.events WHERE app_version IS NOT NULL GROUP BY 1) t")
  [[ $got == "$want" ]] && { echo "examples: ok ($got)"; exit 0; }
  sleep 1
done
echo "examples: stored $got, want $want"
exit 1
