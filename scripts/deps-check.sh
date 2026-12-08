#!/usr/bin/env bash
# Verifies: R-SIM-01 — every module in `go list -m all` must be allowlisted: direct ones in deps.allow
# (adding one requires an ADR), the ones they bring in deps.transitive.
# `scripts/deps-check.sh --update` rewrites deps.transitive; review its diff.
set -euo pipefail
export LC_ALL=C
cd "$(dirname "$0")/.."
list() { go list -m -f "{{if and (not .Main) $1}}{{.Path}}{{end}}" all | sed '/^$/d' | sort; }
direct=$(list '(not .Indirect)')
transitive=$(list .Indirect)
if [[ ${1:-} == --update ]]; then
  printf '%s\n' "$transitive" >deps.transitive
fi
bad=0
while IFS= read -r mod; do
  echo "deps-check: $mod not in deps.allow (needs an ADR)"; bad=1
done < <(comm -23 <(printf '%s\n' "$direct") <(sort deps.allow))
while IFS= read -r mod; do
  echo "deps-check: $mod not in deps.transitive (new transitive module; see --update)"; bad=1
done < <(comm -23 <(printf '%s\n' "$transitive") <(sort deps.transitive))
exit $bad
