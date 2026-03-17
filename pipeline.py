"""
Reference Pipeline
Demonstrates a full data ingestion → transformation → quality check DAG.
Simulates an Intercom-style event pipeline: ingest → transform → validate → deliver.
"""
from __future__ import annotations

import datetime
import random
from typing import Dict, List, Optional, Tuple

from dag_engine import DAG, Task, TriggerRule
from data_quality import (
    DataQualityRunner,
    check_not_null,
    check_unique,
    check_accepted_values,
    check_null_rate,
    check_row_count,
    check_schema,
    check_freshness,
)
from monitoring import PipelineMonitor, SLADefinition

# ---------------------------------------------------------------------------
# Sample data — simulates raw event rows from an ingestion source
# ---------------------------------------------------------------------------
_now = datetime.datetime.utcnow()

SAMPLE_EVENTS: List[dict] = [
    {
        "event_id": f"evt_{i:04d}",
        "user_id": f"user_{random.randint(1, 100):04d}",
        "event_type": random.choice(["page_view", "message_sent", "conversation_started"]),
        "workspace_id": f"ws_{random.randint(1, 10):03d}",
        "occurred_at": (_now - datetime.timedelta(minutes=random.randint(0, 120))).isoformat(),
        "payload_size_bytes": random.randint(100, 5000),
    }
    for i in range(1, 201)
]

# ---------------------------------------------------------------------------
# Task callables
# ---------------------------------------------------------------------------

def ingest_events(events: List[dict]) -> dict:
    """Ingest raw events from the source (simulated Kinesis/API pull)."""
    print(f"  Ingesting {len(events)} raw events...")
    return {"rows": events, "count": len(events)}


def validate_raw(events: List[dict]) -> dict:
    """Run data quality checks on the raw ingested data."""
    runner = DataQualityRunner(strict=True)
    checks = [
        check_schema(events, ["event_id", "user_id", "event_type", "occurred_at"], "raw_events"),
        check_not_null(events, "event_id", "raw_events"),
        check_not_null(events, "user_id", "raw_events"),
        check_unique(events, "event_id", "raw_events"),
        check_accepted_values(
            events, "event_type",
            ["page_view", "message_sent", "conversation_started", "conversation_closed"],
            "raw_events"
        ),
        check_null_rate(events, "payload_size_bytes", max_null_rate=0.05, table="raw_events"),
        check_row_count(events, min_rows=10, table="raw_events"),
        check_freshness(events, "occurred_at", max_age_hours=24, table="raw_events"),
    ]
    report = runner.run("raw_events", events, checks)
    return {"passed": report.passed, "error_count": report.error_count}


def transform_events(events: List[dict]) -> dict:
    """
    Transform raw events into a Snowflake-compatible fact table format.
    Applies typing, normalisation, and incremental load logic.
    """
    transformed = []
    for row in events:
        transformed.append({
            "event_id": row["event_id"],
            "user_id": row["user_id"],
            "event_type": row["event_type"].upper(),
            "workspace_id": row.get("workspace_id", "unknown"),
            "occurred_at": row["occurred_at"],
            "payload_kb": round(row.get("payload_size_bytes", 0) / 1024, 2),
            "_loaded_at": datetime.datetime.utcnow().isoformat(),
        })
    print(f"  Transformed {len(transformed)} rows into fact_events schema")
    return {"rows": transformed, "count": len(transformed)}


def validate_transformed(rows: List[dict]) -> dict:
    """Quality gate on the transformed dataset."""
    runner = DataQualityRunner(strict=True)
    checks = [
        check_not_null(rows, "event_id", "fact_events"),
        check_not_null(rows, "_loaded_at", "fact_events"),
        check_null_rate(rows, "payload_kb", max_null_rate=0.02, table="fact_events"),
        check_row_count(rows, min_rows=10, table="fact_events"),
    ]
    report = runner.run("fact_events", rows, checks)
    return {"passed": report.passed}


def aggregate_metrics(rows: List[dict]) -> dict:
    """
    Build workspace-level aggregates — simulates a Snowflake dbt-style mart.
    """
    from collections import Counter
    workspace_counts: Dict[str, int] = Counter(r["workspace_id"] for r in rows)
    event_type_counts: Dict[str, int] = Counter(r["event_type"] for r in rows)
    total_payload_kb = sum(r.get("payload_kb", 0) for r in rows)
    print(f"  Aggregated {len(rows)} rows → {len(workspace_counts)} workspaces, {len(event_type_counts)} event types")
    return {
        "workspace_counts": dict(workspace_counts),
        "event_type_counts": dict(event_type_counts),
        "total_payload_kb": round(total_payload_kb, 2),
    }


def deliver_to_downstream(agg: dict) -> dict:
    """Simulates delivery to a downstream consumer (e.g., Tableau / Snowflake mart)."""
    workspace_count = len(agg.get("workspace_counts", {}))
    print(f"  Delivered aggregates for {workspace_count} workspaces to downstream")
    return {"delivered": True, "workspace_count": workspace_count}


# ---------------------------------------------------------------------------
# Pipeline factory
# ---------------------------------------------------------------------------

def build_pipeline(
    events: List[dict],
    partition_date: Optional[str] = None,
) -> Tuple[DAG, PipelineMonitor]:
    """
    Construct the full DAG and monitor for a given partition.
    """
    dag_id = f"event_pipeline_{partition_date or 'latest'}"
    dag = DAG(dag_id=dag_id, description="Intercom-style event ingestion and transformation pipeline")

    # Capture data in closures
    _events = list(events)
    _transformed: Dict[str, list] = {}
    _aggregated: Dict[str, dict] = {}

    def task_ingest():
        result = ingest_events(_events)
        _transformed["raw"] = result["rows"]
        return result

    def task_validate_raw():
        return validate_raw(_transformed.get("raw", []))

    def task_transform():
        result = transform_events(_transformed.get("raw", []))
        _transformed["fact"] = result["rows"]
        return result

    def task_validate_transformed():
        return validate_transformed(_transformed.get("fact", []))

    def task_aggregate():
        result = aggregate_metrics(_transformed.get("fact", []))
        _aggregated["agg"] = result
        return result

    def task_deliver():
        return deliver_to_downstream(_aggregated.get("agg", {}))

    dag.add_task(Task("ingest", task_ingest, retries=2, retry_delay_s=0.05))
    dag.add_task(Task("validate_raw", task_validate_raw, upstream_ids=["ingest"], retries=1))
    dag.add_task(Task("transform", task_transform, upstream_ids=["validate_raw"], retries=2))
    dag.add_task(Task("validate_transformed", task_validate_transformed, upstream_ids=["transform"], retries=1))
    dag.add_task(Task("aggregate", task_aggregate, upstream_ids=["validate_transformed"], retries=1))
    dag.add_task(Task("deliver", task_deliver, upstream_ids=["aggregate"], retries=1))

    slas = [
        SLADefinition("ingest", max_duration_ms=5000),
        SLADefinition("transform", max_duration_ms=3000),
        SLADefinition("aggregate", max_duration_ms=2000),
        SLADefinition("deliver", max_duration_ms=1000, critical=False),
    ]
    monitor = PipelineMonitor(dag_id=dag_id, slas=slas)

    return dag, monitor


if __name__ == "__main__":
    dag, monitor = build_pipeline(SAMPLE_EVENTS)
    from dag_engine import DAGRunner
    runner = DAGRunner(dag)
    results = runner.run()
    report = monitor.evaluate(results)
    monitor.print_report(report)
