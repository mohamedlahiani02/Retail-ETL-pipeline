# Retail ETL Pipeline

An end-to-end **data-engineering pipeline** that turns raw retail data into
promotion-effectiveness metrics on **Azure Databricks**, following the **Medallion
Architecture** (Bronze → Silver → Gold) and serving the results through a managed
PostgreSQL layer. The pipeline is deployed and operated automatically by the
[BricksDeploy](https://github.com/mohamedlahiani02/BricksDeploy) engine through a Jenkins
CI/CD flow.

It was built during a data-engineering internship, on a real retail dataset of roughly
**156 million transactions** across products, locations, vendors, promotions, and a fiscal
calendar.

---

## What the pipeline does

Retailers run promotions and need to know whether they actually worked. This pipeline
ingests the raw operational data, cleans and validates it, builds a weekly sales fact
table, and computes **promotion-effectiveness metrics** (baseline demand, promotional
lift, incremental sales) that business users and BI tools can consume.

---

## Architecture: the Medallion layers

```
 source files / tables
          │
          ▼
   ┌──────────────┐     raw, as-ingested, permanent history
   │   BRONZE     │     (Delta tables in Unity Catalog)
   └──────┬───────┘
          ▼
   ┌──────────────┐     validated, cleaned, conformed
   │   SILVER     │     (data-quality checks + weekly sales fact)
   └──────┬───────┘
          ▼
   ┌──────────────┐     business metrics: baseline, lift, incremental
   │    GOLD       │    (promotion effectiveness)
   └──────┬───────┘
          ▼
   ┌──────────────┐     live serving for apps / BI
   │   LAKEBASE    │    (managed PostgreSQL, synced from Gold)
   └──────────────┘
```

### Bronze — raw ingestion
Twelve source tables are ingested into Bronze Delta tables using four patterns chosen per
table:
- **Auto Loader** incremental ingestion for high-volume sales transactions (appends only new partitions).
- **MERGE upsert** for slowly changing dimension tables.
- **Full overwrite** for small static reference tables.
- **One-time batch** for rarely changing tables.

A watermark table tracks the last successfully processed partition per table, so
ingestion is **idempotent** across re-runs.

### Silver — validation and conformance
The Silver layer is where the data first becomes a trustworthy analytical asset. A
compiled **Scala data-quality JAR** runs five families of checks, in foreign-key
dependency order (parents before children):
- **Null checks** (missing identifiers or dates)
- **Duplicate-key checks** (repeated business entities)
- **Referential-integrity checks** (transactions/promotions against parent entities)
- **Domain checks** (categorical values within accepted vocabularies)
- **Date-order checks** (temporal consistency)

Validated records are then transformed into the central **weekly sales fact table**:
sales transactions are joined to their lines, items are resolved to a canonical product
through the product hierarchy, each date is mapped to a fiscal week, a promotional flag is
derived at the product–location–week grain, and measures (`total_units`,
`total_sales_dollars`) are aggregated.

### Gold — promotion-effectiveness metrics
A Python (PySpark) job computes three metrics per product–location:
- **Baseline demand** — expected non-promotional sales, estimated from historical
  non-promotional weeks (with fallback to broader aggregation levels when history is thin).
- **Promotional impact** — observed sales during promotion-affected weeks.
- **Incremental effect** — observed promotional sales minus the baseline.

Results are written to curated Gold Delta tables.

### Serving — Lakebase
The Gold metrics are exposed to downstream applications through **Lakebase** (managed
PostgreSQL). A synced table continuously replicates the curated Gold table, so consumers
query live analytical results through a standard PostgreSQL interface.

---

## How it is deployed (DataOps)

The pipeline is not deployed by hand. The **BricksDeploy** engine packages and ships it
through a Jenkins CI/CD pipeline running on Kubernetes:

1. On a **pull request**, the pipeline lints, tests, builds the Python wheel and Scala JAR,
   uploads them to Unity Catalog Volumes, deploys a temporary job, runs it end-to-end, and
   cleans up.
2. On a **merge to `main`**, the same hash-named artifacts are reused (no rebuild) and the
   permanent job is deployed idempotently.

Every artifact is versioned by its Git commit hash, so a deployed job is always traceable
to the source that produced it. See the
[BricksDeploy repository](https://github.com/mohamedlahiani02/BricksDeploy) for the
deployment engine itself.

---

## Tech stack

- **Languages:** Python (PySpark), Scala 2.12
- **Processing:** Apache Spark on Azure Databricks
- **Storage:** Delta Lake (Bronze/Silver/Gold), Unity Catalog
- **Ingestion:** Databricks Auto Loader, MERGE, Lakeflow Connect
- **Serving:** Lakebase (managed PostgreSQL)
- **Orchestration:** Databricks Workflows (Jobs)
- **CI/CD & deployment:** Jenkins, Docker, BricksDeploy
- **API service:** Akka HTTP (Scala) exposing the Gold metrics

---

## Repository layout

```
deployer_configs/        # job, parameter, and target definitions consumed by BricksDeploy
notebooks/               # Databricks notebooks: ingestion (Bronze) and Silver aggregation
  ├── 1-Ingestion/       # Auto Loader, MERGE, parquet, and Lakebase ingestion
  └── 3-SilverAgg/       # weekly sales fact construction
python_transformations/  # Gold-layer metrics (PySpark wheel: promo_metrics)
scala_transformations/   # Silver data-quality checks (compiled JAR)
promo-metrics-api/       # Akka HTTP service exposing the Gold metrics
Jenkinsfile              # multi-mode CI/CD pipeline (build, validate, deploy, trigger)
```

---

## Key data-engineering ideas demonstrated

- **Medallion architecture** with clear quality gates between layers.
- **Idempotent ingestion** via watermarking, so re-runs don't duplicate data.
- **Data-quality validation as code** (typed Scala checks) before data is trusted.
- **Separation of compute and serving** (Delta lakehouse for analytics, Lakebase for live access).
- **DataOps**: the whole pipeline is version-controlled, tested, and deployed through CI/CD,
  not clicked together by hand.

---

*Built during a data-engineering internship. Author: Mohamed Lahiani.*
