# ADR 0002: Spark Structured Streaming for writing to Iceberg

**Status:** Proposed (confirm in M3)

## Context

Change events must be applied to Iceberg tables as upserts and deletes, with exactly-once results, from Python.

## Options

| Option | Upserts and deletes into Iceberg | Python | Notes |
|---|---|---|---|
| **Spark Structured Streaming, `foreachBatch` + `MERGE INTO`** | Mature, full SQL MERGE | PySpark | Micro-batches (seconds); widely used in industry |
| Flink (+ Flink CDC) with the Iceberg upsert sink | Supported (equality deletes) | PyFlink is less mature | Lower latency; equality deletes need more compaction |
| Kafka Connect Iceberg sink | Basic upserts | No code | Little control over ordering and deduplication |
| Python consumer + PyIceberg | Upserts added recently | Plain Python | Simple, but exactly-once and scaling are on us |

## Decision

Spark Structured Streaming. Each micro-batch deduplicates by key, keeping the highest LSN, then runs one `MERGE INTO` that never lets an older LSN overwrite a newer one. The 60-second freshness target leaves plenty of room for micro-batches.

## Consequences

- Latency is seconds, not milliseconds. That is fine for analytics.
- Each batch writes small files, so compaction is required (M3).
- Spark runs in a container locally; the README will document memory needs.
