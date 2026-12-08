# ADR 0002 — Architectural patterns

**Status:** accepted (2026-12-06)

**Context:** The system transports and organises data; it has no rich business domain.

**Decision:** Pipes and Filters for the ingest and worker pipelines (`Stage` interface, broker as durable pipe); Hexagonal architecture at the borders (ports in `internal/ports`, adapters in `internal/adapters`); metadata-driven behaviour from the catalog (validation, views, indexes, masking).

**Consequences:** Every stage is testable in isolation; new behaviour = new stage or catalog data; storage engines are swappable behind `EventSink` / `ArchiveStore`.
