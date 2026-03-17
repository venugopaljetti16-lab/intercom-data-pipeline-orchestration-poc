"""
Tests for the Intercom Data Pipeline Orchestration POC.
Covers DAG engine, data quality checks, monitoring, and backfill.
"""
import datetime
import sys
import os

# Add parent directory to path for imports
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import pytest

from dag_engine import (
    DAG, Task, DAGRunner, DAGValidationError, TaskStatus, TriggerRule, TaskResult
)
from data_quality import (
    check_not_null, check_unique, check_accepted_values,
    check_null_rate, check_row_count, check_schema, check_freshness,
    DataQualityRunner,
)
from monitoring import PipelineMonitor, SLADefinition, PipelineHealthReport
from backfill import BackfillEngine, BackfillRun
from pipeline import build_pipeline, SAMPLE_EVENTS


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

@pytest.fixture
def simple_events():
    return [
        {"event_id": f"e{i}", "user_id": f"u{i}", "event_type": "page_view",
         "occurred_at": datetime.datetime.utcnow().isoformat(), "payload_size_bytes": 100}
        for i in range(1, 21)
    ]


@pytest.fixture
def sample_dag():
    dag = DAG("test_dag")
    dag.add_task(Task("a", lambda: {"x": 1}))
    dag.add_task(Task("b", lambda: {"x": 2}, upstream_ids=["a"]))
    dag.add_task(Task("c", lambda: {"x": 3}, upstream_ids=["b"]))
    return dag


# ---------------------------------------------------------------------------
# DAG Engine Tests
# ---------------------------------------------------------------------------

class TestDAGValidation:
    def test_valid_dag_passes(self, sample_dag):
        sample_dag.validate()  # should not raise

    def test_duplicate_task_id_raises(self):
        dag = DAG("dup")
        dag.add_task(Task("a", lambda: {}))
        with pytest.raises(DAGValidationError, match="Duplicate"):
            dag.add_task(Task("a", lambda: {}))

    def test_unknown_upstream_raises(self):
        dag = DAG("bad")
        dag.add_task(Task("a", lambda: {}, upstream_ids=["nonexistent"]))
        with pytest.raises(DAGValidationError, match="unknown upstream"):
            dag.validate()

    def test_cycle_detection(self):
        dag = DAG("cycle")
        dag.add_task(Task("a", lambda: {}, upstream_ids=["b"]))
        dag.add_task(Task("b", lambda: {}, upstream_ids=["a"]))
        with pytest.raises(DAGValidationError, match="[Cc]ycle"):
            dag.validate()

    def test_topological_order_linear(self, sample_dag):
        order = sample_dag.topological_order()
        assert order.index("a") < order.index("b") < order.index("c")

    def test_topological_order_diamond(self):
        dag = DAG("diamond")
        dag.add_task(Task("a", lambda: {}))
        dag.add_task(Task("b", lambda: {}, upstream_ids=["a"]))
        dag.add_task(Task("c", lambda: {}, upstream_ids=["a"]))
        dag.add_task(Task("d", lambda: {}, upstream_ids=["b", "c"]))
        order = dag.topological_order()
        assert order.index("a") < order.index("b")
        assert order.index("a") < order.index("c")
        assert order.index("b") < order.index("d")
        assert order.index("c") < order.index("d")


class TestDAGRunner:
    def test_all_tasks_succeed(self, sample_dag):
        runner = DAGRunner(sample_dag)
        results = runner.run()
        assert all(r.status == TaskStatus.SUCCESS for r in results.values())

    def test_output_captured(self):
        dag = DAG("out")
        dag.add_task(Task("a", lambda: {"value": 42}))
        runner = DAGRunner(dag)
        results = runner.run()
        assert results["a"].output == {"value": 42}

    def test_retry_on_failure(self):
        call_count = {"n": 0}
        def flaky():
            call_count["n"] += 1
            if call_count["n"] < 3:
                raise RuntimeError("transient error")
            return {"ok": True}

        dag = DAG("retry_dag")
        dag.add_task(Task("flaky", flaky, retries=2, retry_delay_s=0.0))
        runner = DAGRunner(dag)
        results = runner.run()
        assert results["flaky"].status == TaskStatus.SUCCESS
        assert call_count["n"] == 3

    def test_task_fails_after_all_retries(self):
        dag = DAG("fail_dag")
        dag.add_task(Task("always_fail", lambda: (_ for _ in ()).throw(RuntimeError("boom")), retries=1, retry_delay_s=0.0))
        runner = DAGRunner(dag)
        results = runner.run()
        assert results["always_fail"].status == TaskStatus.FAILED

    def test_upstream_failure_propagates(self):
        dag = DAG("prop")
        dag.add_task(Task("fail_task", lambda: (_ for _ in ()).throw(RuntimeError("x")), retries=0, retry_delay_s=0.0))
        dag.add_task(Task("child", lambda: {}, upstream_ids=["fail_task"]))
        runner = DAGRunner(dag)
        results = runner.run()
        assert results["fail_task"].status == TaskStatus.FAILED
        assert results["child"].status == TaskStatus.UPSTREAM_FAILED

    def test_all_done_trigger_runs_after_failure(self):
        dag = DAG("all_done")
        dag.add_task(Task("fail_task", lambda: (_ for _ in ()).throw(RuntimeError("x")), retries=0, retry_delay_s=0.0))
        dag.add_task(Task(
            "always_run", lambda: {"ran": True},
            upstream_ids=["fail_task"],
            trigger_rule=TriggerRule.ALL_DONE
        ))
        runner = DAGRunner(dag)
        results = runner.run()
        assert results["always_run"].status == TaskStatus.SUCCESS

    def test_duration_recorded(self):
        dag = DAG("dur")
        dag.add_task(Task("t", lambda: {}))
        runner = DAGRunner(dag)
        results = runner.run()
        assert results["t"].duration_ms >= 0


# ---------------------------------------------------------------------------
# Data Quality Tests
# ---------------------------------------------------------------------------

class TestDataQualityChecks:
    def test_not_null_passes(self, simple_events):
        check = check_not_null(simple_events, "event_id", "t")
        assert check.passed

    def test_not_null_fails(self, simple_events):
        data = [{"event_id": None}]
        check = check_not_null(data, "event_id", "t")
        assert not check.passed

    def test_unique_passes(self, simple_events):
        check = check_unique(simple_events, "event_id", "t")
        assert check.passed

    def test_unique_fails(self):
        data = [{"event_id": "dup"}, {"event_id": "dup"}]
        check = check_unique(data, "event_id", "t")
        assert not check.passed

    def test_accepted_values_passes(self, simple_events):
        check = check_accepted_values(
            simple_events, "event_type",
            ["page_view", "message_sent", "conversation_started"],
            "t"
        )
        assert check.passed

    def test_accepted_values_fails(self):
        data = [{"event_type": "INVALID"}]
        check = check_accepted_values(data, "event_type", ["page_view"], "t")
        assert not check.passed

    def test_null_rate_passes(self, simple_events):
        check = check_null_rate(simple_events, "payload_size_bytes", max_null_rate=0.1, table="t")
        assert check.passed

    def test_null_rate_fails(self):
        data = [{"val": None}] * 10 + [{"val": 1}]
        check = check_null_rate(data, "val", max_null_rate=0.5, table="t")
        assert not check.passed

    def test_row_count_passes(self, simple_events):
        check = check_row_count(simple_events, min_rows=5, table="t")
        assert check.passed

    def test_row_count_fails(self):
        check = check_row_count([{"a": 1}], min_rows=10, table="t")
        assert not check.passed

    def test_schema_check_passes(self, simple_events):
        check = check_schema(simple_events, ["event_id", "user_id"], "t")
        assert check.passed

    def test_schema_check_fails(self, simple_events):
        check = check_schema(simple_events, ["event_id", "nonexistent_col"], "t")
        assert not check.passed

    def test_freshness_passes(self, simple_events):
        check = check_freshness(simple_events, "occurred_at", max_age_hours=1, table="t")
        assert check.passed

    def test_freshness_fails(self):
        old_ts = (datetime.datetime.utcnow() - datetime.timedelta(hours=48)).isoformat()
        data = [{"ts": old_ts}]
        check = check_freshness(data, "ts", max_age_hours=1, table="t")
        assert not check.passed

    def test_quality_runner_raises_on_failure(self):
        runner = DataQualityRunner(strict=True)
        data = [{"id": None}]
        checks = [check_not_null(data, "id", "t")]
        with pytest.raises(ValueError, match="Data quality FAILED"):
            runner.run("t", data, checks)

    def test_quality_runner_no_raise_when_not_strict(self):
        runner = DataQualityRunner(strict=False)
        data = [{"id": None}]
        checks = [check_not_null(data, "id", "t")]
        report = runner.run("t", data, checks)
        assert not report.passed  # no exception raised


# ---------------------------------------------------------------------------
# Monitoring Tests
# ---------------------------------------------------------------------------

class TestMonitoring:
    def _make_results(self, **kwargs) -> dict:
        out = {}
        for task_id, status in kwargs.items():
            out[task_id] = TaskResult(task_id, status, 1, 50.0)
        return out

    def test_healthy_report(self):
        monitor = PipelineMonitor("test_dag")
        results = self._make_results(a=TaskStatus.SUCCESS, b=TaskStatus.SUCCESS)
        report = monitor.evaluate(results)
        assert report.healthy
        assert report.success_rate == 1.0

    def test_failed_task_unhealthy(self):
        monitor = PipelineMonitor("test_dag")
        results = self._make_results(a=TaskStatus.SUCCESS, b=TaskStatus.FAILED)
        report = monitor.evaluate(results)
        assert not report.healthy
        assert report.failed == 1

    def test_sla_breach_detected(self):
        slas = [SLADefinition("slow_task", max_duration_ms=100, critical=True)]
        monitor = PipelineMonitor("test_dag", slas=slas)
        results = {"slow_task": TaskResult("slow_task", TaskStatus.SUCCESS, 1, 500.0)}
        report = monitor.evaluate(results)
        assert len(report.sla_breaches) == 1
        assert not report.healthy

    def test_sla_warning_not_unhealthy(self):
        slas = [SLADefinition("slow_task", max_duration_ms=100, critical=False)]
        monitor = PipelineMonitor("test_dag", slas=slas)
        results = {"slow_task": TaskResult("slow_task", TaskStatus.SUCCESS, 1, 500.0)}
        report = monitor.evaluate(results)
        assert len(report.sla_breaches) == 1
        assert report.healthy  # non-critical breach doesn't fail health

    def test_history_accumulated(self):
        monitor = PipelineMonitor("test_dag")
        for _ in range(3):
            results = self._make_results(a=TaskStatus.SUCCESS)
            monitor.evaluate(results)
        assert len(monitor.history) == 3


# ---------------------------------------------------------------------------
# Backfill Tests
# ---------------------------------------------------------------------------

class TestBackfill:
    def test_backfill_runs_all_dates(self):
        call_log = []
        def factory(partition_date):
            call_log.append(partition_date)
            dag = DAG(f"dag_{partition_date}")
            dag.add_task(Task("t", lambda: {}))
            return dag

        engine = BackfillEngine(factory)
        start = datetime.date(2025, 1, 1)
        end = datetime.date(2025, 1, 5)
        runs = engine.run(start, end)
        assert len(runs) == 5
        assert len(call_log) == 5

    def test_backfill_skips_succeeded(self):
        call_log = []
        def factory(partition_date):
            call_log.append(partition_date)
            dag = DAG(f"dag_{partition_date}")
            dag.add_task(Task("t", lambda: {}))
            return dag

        engine = BackfillEngine(factory, skip_succeeded=True)
        start = datetime.date(2025, 1, 1)
        end = datetime.date(2025, 1, 3)
        already_done = [datetime.date(2025, 1, 2)]
        runs = engine.run(start, end, already_succeeded=already_done)
        assert len(runs) == 2  # skipped Jan 2
        assert datetime.date(2025, 1, 2) not in call_log

    def test_backfill_summary(self):
        def factory(d):
            dag = DAG(f"d_{d}")
            dag.add_task(Task("t", lambda: {}))
            return dag

        engine = BackfillEngine(factory)
        start = datetime.date(2025, 3, 1)
        end = datetime.date(2025, 3, 3)
        engine.run(start, end)
        summary = engine.summary()
        assert summary["total_partitions"] == 3
        assert summary["succeeded"] == 3
        assert summary["success_rate"] == 1.0


# ---------------------------------------------------------------------------
# Full Pipeline Integration Tests
# ---------------------------------------------------------------------------

class TestFullPipeline:
    def test_pipeline_runs_successfully(self, simple_events):
        dag, monitor = build_pipeline(simple_events)
        runner = DAGRunner(dag)
        results = runner.run()
        assert all(r.status == TaskStatus.SUCCESS for r in results.values())

    def test_pipeline_health_report_healthy(self, simple_events):
        dag, monitor = build_pipeline(simple_events)
        runner = DAGRunner(dag)
        results = runner.run()
        report = monitor.evaluate(results)
        assert report.healthy

    def test_pipeline_with_sample_events(self):
        dag, monitor = build_pipeline(SAMPLE_EVENTS)
        runner = DAGRunner(dag)
        results = runner.run()
        assert results["deliver"].status == TaskStatus.SUCCESS

    def test_pipeline_dag_valid(self, simple_events):
        dag, _ = build_pipeline(simple_events)
        dag.validate()
        order = dag.topological_order()
        assert "ingest" in order
        assert "deliver" in order
        assert order.index("ingest") < order.index("deliver")
