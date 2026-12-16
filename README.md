# NHL Tickets CDC Lakehouse

A **real-time change data capture (CDC) pipeline** that streams every insert, update and delete from a ticket marketplace's Postgres database into an **Apache Iceberg lakehouse**, models it with **dbt** (including SCD2 history), and runs against stated freshness and correctness targets.

It is the third project in a set. The first two are daily batch pipelines over the public NHL API. This one covers streaming:

| Repo | Pattern | Source |
|---|---|---|
| [nhldata_integrations_clickhouse](https://github.com/KarisBisong/nhldata_integrations_clickhouse) | Batch ELT, lake + warehouse | Public REST API |
| [nhl_rag_pipeline](https://github.com/KarisBisong/nhl_rag_pipeline) | Retrieval data pipeline (RAG) | Files in the lake |
| **nhl_tickets_cdc_lakehouse** (this repo) | Streaming CDC into a lakehouse | Operational database |

> **Status:** Milestone 1 done. The CDC source, event stream and load generator run, and an integration test in CI checks that every change reaches its topic. Everything else below is the design and is marked as planned. See [docs/PLAN.md](docs/PLAN.md).

```mermaid
flowchart LR
    GEN["Load generator<br/>(Python)"] -->|"orders, price changes,<br/>refunds, deletes"| PG[("Postgres 17<br/>OLTP, logical replication")]
    PG -->|"WAL (pgoutput)"| DBZ["Debezium<br/>Kafka Connect"]
    DBZ --> RP[["Redpanda<br/>topics + Schema Registry"]]
    RP -->|"Spark Structured Streaming<br/>foreachBatch MERGE"| BR[("Iceberg bronze<br/>change log")]
    BR --> SV[("Iceberg silver<br/>current state")]
    SV -->|"dbt"| GD[("Iceberg gold<br/>SCD2 dims, facts")]
    GD --> TR["Trino<br/>queries"]
    RP -. "bad records" .-> DLQ[["Dead-letter topic"]]
```

## What it will demonstrate

| Concept | How |
|---|---|
| **Log-based CDC** | Debezium reads Postgres's write-ahead log: no polling, no `updated_at` queries, deletes included. `REPLICA IDENTITY FULL` gives the before and after values of every change. |
| **Correct upserts and deletes** | Each event's key is the row's primary key. The stream applies changes with Iceberg `MERGE INTO`, ordered by the source log position (LSN), so replays and out-of-order batches never overwrite newer data. |
| **Exactly-once results** | Kafka offsets are committed with the Iceberg snapshot. Killing the job partway through and restarting gives no duplicates and no gaps, and a test proves it. |
| **Schema changes and data contracts** | Avro schemas in a registry with a compatibility rule. Adding a nullable column flows through on its own. A breaking change fails CI before it ships. |
| **Lakehouse table management** | Iceberg on object storage: time travel, compaction of small streaming files, snapshot expiry, partition evolution. |
| **Dimensional modeling** | dbt builds an SCD2 customer dimension (loyalty tier history) and order and price-change facts from the change log. |
| **Operations** | Freshness and latency targets, consumer-lag metrics, a dead-letter topic, source-to-lake reconciliation and a runbook. |
| **Infrastructure as code and CI** | Terraform for storage, catalog and credentials. GitHub Actions for lint, tests, schema checks, `dbt build` and `terraform plan`. |

## Targets

These are the bar the pipeline is built to meet. Measured results will replace them as milestones land.

| Target | Value |
|---|---|
| Freshness: database commit to queryable in silver (p95) | under 60 seconds |
| Sustained load handled with no growing lag | 500 changes/second |
| Correctness after a crash and restart | 0 duplicates, 0 missing rows (reconciled against Postgres) |
| Cost of running it | under $5/month in the cloud setup |

## Source data model

A ticket marketplace for NHL games (schema in [sql/oltp_schema.sql](sql/oltp_schema.sql)):

| Table | Change pattern it exercises |
|---|---|
| `teams` | Reference data, captured by the initial snapshot |
| `customers` | Updates to `loyalty_tier` (SCD2 downstream); hard deletes for erasure requests |
| `games` | Status changes (scheduled → final / postponed) |
| `listings` | High-volume price updates (dynamic pricing) |
| `orders` | Status changes (pending → paid → refunded); pending orders that time out are hard-deleted |
| `order_items` | Composite primary key; cascading deletes |

## Key design decisions

| Decision | Reasoning |
|---|---|
| **Log-based CDC (Debezium), not query polling** | Catches deletes and every intermediate change, puts no query load on the source, and orders events by log position. See [ADR 0001](docs/adr/0001-log-based-cdc-with-debezium.md). |
| **Redpanda instead of Apache Kafka** | Same Kafka API, one container, built-in Schema Registry. Nothing in the pipeline depends on Redpanda specifically. |
| **Spark Structured Streaming with `foreachBatch` MERGE** | Iceberg's most mature write path for upserts and deletes, in Python. See [ADR 0002](docs/adr/0002-spark-structured-streaming-for-merge.md). |
| **Bronze keeps every change, silver keeps current state** | Bronze is append-only and replayable (it plays the role the raw R2 files play in the batch repo). Silver can be rebuilt from bronze at any time. |
| **Iceberg on R2 with the R2 Data Catalog** | An open table format any engine can read, a managed REST catalog, and no egress fees. See [ADR 0003](docs/adr/0003-iceberg-on-r2-data-catalog.md). |
| **The publication lists captured tables explicitly** | A new table in the source is not streamed until someone adds it on purpose. |
| **`updated_at` set by a trigger, not the app** | Reconciliation compares source and lake; that only works if the timestamp can be trusted. |

## Running it locally

**Requirements:** Docker, Python 3.12.

**1. Configure.** Copy `.env.example` to `.env` and set a Postgres password.

**2. Start Postgres, Redpanda, Debezium and the Redpanda Console.** The OLTP schema is applied on first start.
```
docker compose up -d --wait
```

**3. Register the CDC connector** (safe to re-run).
```
./scripts/register_connector.sh
```

**4. Generate activity.** `loadgen` plays the marketplace's customers, sellers and league: sign-ups, price changes, orders, refunds and deletions. It reports replication slot lag as it runs.
```
python3.12 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
python -m loadgen --rate 50 --duration 60
```

**5. Watch changes arrive.** Open the Redpanda Console at http://localhost:8080, or:
```
docker exec tix_redpanda rpk topic consume tix.tickets.customers
```

**6. Run the tests.** The integration test uses the running stack and only adds data.
```
pytest -m "not integration"   # seconds, no Docker
pytest -m integration         # about a minute
```

| Service | Host port |
|---|---|
| Postgres (OLTP) | 5434 |
| Redpanda Kafka API | 19092 |
| Schema Registry | 18081 |
| Kafka Connect REST | 8083 |
| Redpanda Console | 8080 |

The ports avoid the other two repos, so all three can run at the same time.

## Project structure

```
.
├── compose.yaml                      # Postgres, Redpanda, Debezium Connect, Console
├── sql/oltp_schema.sql               # source schema, triggers, publication, reference data
├── connect/                          # Debezium connector config (credentials substituted at registration)
├── scripts/register_connector.sh     # idempotent connector registration
├── loadgen/                          # M1: realistic workload generator
├── streaming/                        # M3: Spark Structured Streaming jobs (bronze, silver)
├── transform/                        # M4: dbt project (SCD2 dims, facts)
├── infra/terraform/                  # M5: R2 bucket, catalog, scoped tokens
├── tests/                            # unit, integration, crash-recovery tests
└── docs/
    ├── PLAN.md                       # milestones and definition of done
    └── adr/                          # architecture decision records
```

## Roadmap

See [docs/PLAN.md](docs/PLAN.md) for the full plan.

- [x] **M1** CDC source and stream: Postgres → Debezium → Redpanda, load generator, integration test in CI
- [ ] **M2** Data contracts: Avro, Schema Registry compatibility, dead-letter topic
- [ ] **M3** Lakehouse: Spark streaming into Iceberg bronze and silver, exactly-once, crash test
- [ ] **M4** Modeling: dbt SCD2 customer dimension, facts, Trino
- [ ] **M5** Infrastructure and CI: Terraform, full GitHub Actions pipeline
- [ ] **M6** Operations and results: metrics, reconciliation, load test, runbook, measured numbers in this README
