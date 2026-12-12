# ADR 0003: Iceberg tables on Cloudflare R2 with the R2 Data Catalog

**Status:** Proposed (confirm in M3)

## Context

The lakehouse needs object storage and an Iceberg catalog. The batch repo already uses R2. MinIO no longer publishes Docker images, which removes the usual local option.

## Options

| Option | Cost | Ops | Notes |
|---|---|---|---|
| **R2 + R2 Data Catalog** (managed Iceberg REST catalog) | Free tier covers it, no egress fees | Nothing to run | Standard REST catalog API: Spark, Trino, PyIceberg and ClickHouse all read it |
| Local S3-compatible store + self-hosted REST catalog (e.g. Lakekeeper) | Free | Two more containers | Fully offline; less realistic |
| AWS S3 + Glue | Low, but egress costs | Managed | The most common setup in job postings |

## Decision

R2 with the R2 Data Catalog, created by Terraform. Bronze, silver and gold are namespaces in one catalog.

## Consequences

- Needs internet access and an R2 account to run M3 and later; M1 and M2 stay fully local.
- Because the catalog is a standard REST catalog, moving to S3 and Glue or another REST catalog only changes configuration, not code. The README will say so.
