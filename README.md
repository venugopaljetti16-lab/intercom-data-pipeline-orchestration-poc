# Intercom Data Pipeline Orchestration POC

**Airflow-inspired DAG orchestration engine with retry logic, backfill, data quality checks, and pipeline health monitoring.**

A proof-of-concept data infrastructure platform demonstrating the core patterns of a production Airflow + Snowflake + AWS data stack. Implements task dependency graphs, retry logic, backfill workflows, data quality integration, and SLA monitoring — all in pure Python, no external services required.

---

## What This Demonstrates

| Concept | Implementation |
|---|---|
| **DAG orchestration** | Topological execution with dependency graph, cycle detection, and task isolation |
| **Retry logic** | Per-task configurable retries with delay — mirrors Airflow's `retries` + `retry_delay` |
| **Trigger rules** | `ALL_SUCCESS`, `ALL_DONE`, `ONE_SUCCESS` — controls when downstream tasks run |
| **Upstream failure propagation** | Failed tasks mark dependents as `UPSTREAM_FAILED`, not silently skipped |
| **Backfill engine** | Date-partitioned re-runs with idempotent skip-on-success logic |
| **Data quality checks** | not_null, unique, accepted_values, null_rate, row_count, schema_drift, freshness |
| **Pipeline health monitoring** | SLA tracking, failure detection, success rate, operational alerting |
| **CLI tooling** | Self-serve `run`, `status`, `validate`, `backfill` commands |

---

## Architecture

```
Raw Events (dict list — simulates Kinesis/API source)
│
│  pipeline.py: build_pipeline()
▼
Task: ingest
│  Pulls raw events, simulates Kinesis-style ingestion
▼
Task: validate_raw
│  schema check, not_null, unique, accepted_values, null_rate, freshness
▼
Task: transform
│  Applies typing, normalisation → Snowflake-compatible fact_events schema
▼
Task: validate_transformed
│  not_null, null_rate, row_count on transformed data
▼
Task: aggregate
│  Workspace-level aggregates → simulates dbt-style mart table
▼
Task: deliver
   Delivers to downstream consumer (Tableau/Snowflake mart simulation)

          │  monitoring.py
          ▼
Pipeline Health Report
├── SLA breach detection (per-task max_duration_ms)
├── Failure alerting
├── Success rate calculation
└── Run history for trend analysis
```

---

## Data Quality Checks

| Check | What It Validates |
|---|---|
| **not_null** | Column has no NULL values |
| **unique** | Column has no duplicates |
| **accepted_values** | Column values within approved set |
| **null_rate** | NULL rate does not exceed threshold (anomaly) |
| **row_count** | Table has at least N rows (detects empty loads) |
| **schema_drift** | All required columns present |
| **freshness** | Latest record within time window |

---

## Quickstart

```bash
pip install -r requirements.txt

# Run the full pipeline
python pipeline.py

# CLI commands
python cli.py run
python cli.py status
python cli.py validate
python cli.py backfill --start 2025-01-01 --end 2025-01-07

# Run tests
pytest tests/ -v
```

---

## Docker

```bash
docker build -t intercom-pipeline-poc .
docker run --rm intercom-pipeline-poc
```

---

## Extending to Production (Airflow + Snowflake + AWS)

To migrate this to a production stack:
1. Replace `DAG` / `Task` classes with Airflow `DAG` / `PythonOperator` definitions
2. Replace in-memory data with Snowflake connector queries (`snowflake-connector-python`)
3. Replace simulated ingest with `boto3` Kinesis consumer or S3 batch reader
4. Port `data_quality.py` checks into dbt `schema.yml` generic tests
5. Replace `PipelineMonitor` with Airflow SLA miss callbacks + Prometheus/Grafana alerting
6. Deploy `cli.py` commands as Airflow CLI wrappers for self-serve pipeline management

---

## Author

Venu Gopal Jetti | [LinkedIn](https://www.linkedin.com/in/venu-gopal-jetti-6a412124b/) | [GitHub](https://github.com/venugopaljetti16-lab)
