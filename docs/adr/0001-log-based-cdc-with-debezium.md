# ADR 0001: Log-based CDC with Debezium

**Status:** Accepted

## Context

The lakehouse must reflect every change in the ticket database: inserts, updates and hard deletes. That includes changes that are later overwritten, such as a price that changed three times in a minute.

## Options

| Option | Deletes | Intermediate changes | Load on source | Ordering |
|---|---|---|---|---|
| Poll by `updated_at` | Missed | Missed between polls | Repeated queries | By timestamp (ties, clock skew) |
| Triggers into an outbox table | Yes | Yes | Extra writes on every transaction | By outbox sequence |
| **Log-based CDC (Debezium on the WAL)** | Yes | Yes | Reads the log only | By log position (LSN) |

## Decision

Debezium's Postgres connector with the built-in `pgoutput` plugin, reading an explicit publication (`tickets_cdc`). `REPLICA IDENTITY FULL` on captured tables so updates and deletes carry the full before value.

## Consequences

- A replication slot holds WAL on the source until Debezium confirms it. If the connector stops, the source's disk fills up. Slot size must be monitored and alerted on (M6).
- `REPLICA IDENTITY FULL` makes WAL larger for updates. Acceptable at this volume; at higher volume, use it only on tables whose old values are needed.
- Kafka Connect becomes a component to run and watch.
