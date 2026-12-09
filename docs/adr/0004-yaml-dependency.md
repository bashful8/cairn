# ADR 0004 — YAML dependency for `events.yaml`

**Status:** accepted (2026-12-08)

**Context:** The architecture requires `cairn push/pull` to sync `events.yaml`. The standard library has no YAML
parser, and `deps.allow` requires an ADR for each new direct dependency (R-SIM-01).

**Decision:** Add `gopkg.in/yaml.v3` v3.0.1. It was already in the module graph, has no dependencies of its own at
run time, and supports rejecting unknown fields.

**Consequences:** The library is no longer maintained by its authors. It only parses files that an operator
chooses to push, never ingested traffic.
