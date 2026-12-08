# ADR 0001 — Core stack

**Status:** accepted (2026-12-06)

**Context:** Universal event analytics must ingest reliably, store comprehensively, stay simple and fast, and depend on few external services.

**Decision:** Monolithic Go binary; NATS JetStream as broker (log semantics, replay, `Nats-Msg-Id` dedup, pull batching, light ops; chosen over RabbitMQ, Kafka, Redpanda); Postgres 17 for catalog and hot window; Parquet as complete archive; embedded DuckDB for export and queries; Caddy at the edge. No Prometheus, Grafana, Redis or Kubernetes.

**Consequences:** CGO required (DuckDB) → build in multi-stage Dockerfile; own minimal migration runner; tests without DuckDB use `nocgo` tag.
