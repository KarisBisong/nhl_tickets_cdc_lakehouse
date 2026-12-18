# Plan

Six milestones. Each one ends with something that runs and a "done when" that can be checked. Each milestone is one feature branch → `develop` → `main`, the same flow as the other repos.

## M1: CDC source and event stream

- [x] Postgres 17 with logical replication, OLTP schema, publication, `REPLICA IDENTITY FULL`
- [x] Redpanda (Kafka API + Schema Registry), Debezium Connect, Redpanda Console in Docker Compose
- [x] Idempotent connector registration; credentials substituted from `.env`
- [x] Verified by hand: insert, update (with before value), delete and tombstone arrive on `tix.tickets.customers`
- [x] `loadgen/`: Python workload generator with a configurable rate. Signs up customers, lists seats, changes prices, places, pays and refunds orders, times out pending orders (hard delete), upgrades loyalty tiers, and handles erasure requests (customer delete)
- [x] Integration test: compose up, register, run the generator for 30 seconds, assert each table's topic has the events its workload produces (games and listings are never deleted, order_items never updated, teams only snapshotted), and that replaying each topic rebuilds the Postgres table exactly
- [x] CI runs the integration test

**Done when:** `loadgen --rate 50` runs for 10 minutes and every change is on a topic, with replication slot lag reported. *Met 2026-12-15: 30,000 changes in 600 s, 0 errors, topics match Postgres, peak slot lag 1.9 MB.*

## M2: Data contracts

- [x] Switch converters from JSON to Avro with the Schema Registry (custom Connect image with the Confluent Avro converter: a `Dockerfile` in `connect/`)
- [x] Compatibility rule `FULL_TRANSITIVE`, set as the registry default so it covers every subject, including future tables (`scripts/register_connector.sh`): every version of a topic's schema must be readable by consumers built for any other version. (`BACKWARD`, the earlier choice, allows removing a column, which is the change this milestone has to block.)
- [ ] `contracts/`: the agreed Avro schema for each topic, committed to git
- [ ] Contract test in CI: build the stack from the PR's SQL, fetch the schemas Debezium produces, and check them against `contracts/` with the registry's compatibility API. Add one rule of our own: no field may be removed or renamed, because `FULL` still allows removing an optional field
- [ ] Demo in the README: add a nullable column to `listings`, show it flowing through without a restart

**Done when:** a PR that drops a column fails CI with a readable error.

## M3: Lakehouse (bronze and silver)

- [ ] Terraform (local state for now): R2 bucket, R2 Data Catalog, scoped API token
- [ ] `streaming/bronze.py`: Spark Structured Streaming reads all `tix.tickets.*` topics and appends every change to Iceberg `bronze.<table>_changes` (op, before, after, LSN, source timestamp, Kafka offset)
- [ ] `streaming/silver.py`: `foreachBatch` MERGE from bronze into `silver.<table>` (current state). Applies deletes, deduplicates within a batch by LSN, and never lets an older LSN overwrite a newer one
- [ ] Checkpoints and Iceberg commits give exactly-once results
- [ ] Dead-letter topic for records the streaming job cannot decode, with an alert. (Moved from M2: Kafka Connect only offers a dead-letter queue to connectors that read from topics, and Debezium writes to them.)
- [ ] **Crash test:** kill the job mid-batch under load, restart, reconcile silver against Postgres: 0 differences
- [ ] Maintenance job: compaction (`rewrite_data_files`), snapshot expiry, orphan-file cleanup

**Done when:** the crash test passes in CI-like conditions and p95 commit-to-silver latency is measured.

## M4: Modeling

- [ ] Trino (or ClickHouse's Iceberg engine) as the query engine for gold
- [ ] dbt project in `transform/`
- [ ] `dim_customers` SCD2 built from the bronze change log (valid_from, valid_to, is_current), so history is exact, not sampled
- [ ] `fct_orders`, `fct_listing_price_changes`, `dim_games`, `dim_teams`
- [ ] Tests: SCD2 has no overlapping ranges and exactly one current row per customer; erased customers have no personal data in any layer
- [ ] Short write-up: why SCD2 from the change log, compared with dbt snapshots

**Done when:** "what tier was this customer when they bought these tickets?" is a simple join, and the tests pass.

## M5: Infrastructure and CI

- [ ] Terraform: remote state, `dev` and `prod` workspaces
- [ ] GitHub Actions: ruff, pytest, integration test, schema compatibility, `dbt build` against a temporary namespace, `terraform fmt`/`validate`/`plan` posted on the PR
- [ ] Secrets in GitHub Actions secrets only

**Done when:** a PR shows the Terraform plan and dbt results, and `main` is protected by them.

## M6: Operations and results

- [ ] Metrics: consumer lag, end-to-end freshness (source commit time to silver commit time), replication slot size, DLQ count
- [ ] Alerts on freshness over target and on replication slot growth (a stuck slot fills the source's disk)
- [ ] Reconciliation job: row counts and checksums per table, Postgres vs silver
- [ ] Load test at 50, 200 and 500 changes/second; record lag and latency
- [ ] Erasure request (customer delete) proven removed from bronze, silver and gold, including old Iceberg snapshots once expired
- [ ] `docs/RUNBOOK.md`: connector failed, slot growing, schema rejected, job lagging, how to backfill
- [ ] README Results section with the measured numbers, the way the RAG repo has one

**Done when:** the README's targets table shows measured values.

## Interview talking points this sets up

- Why log-based CDC catches what polling misses (deletes, intermediate states)
- How to get exactly-once results from at-least-once delivery (idempotent MERGE keyed by LSN)
- What breaks when a replication slot gets stuck, and how it is monitored
- Why streaming into Iceberg needs compaction, and what it cost before and after
- How a schema change is caught before it reaches production
- Handling erasure requests in an append-only, time-travel table format
