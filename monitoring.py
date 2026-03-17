"""
Pipeline Health Monitoring
SLA tracking, failure detection, and operational alerting.
"""
from __future__ import annotations

import datetime
from dataclasses import dataclass, field
from typing import Dict, List, Optional

from dag_engine import TaskResult, TaskStatus


@dataclass
class SLADefinition:
    task_id: str
    max_duration_ms: float
    critical: bool = True   # if True, SLA breach is an error; else warning


@dataclass
class SLABreach:
    task_id: str
    actual_ms: float
    limit_ms: float
    critical: bool

    @property
    def message(self) -> str:
        return (
            f"SLA BREACH [{('CRITICAL' if self.critical else 'WARNING')}] "
            f"task '{self.task_id}': {self.actual_ms:.0f}ms > {self.limit_ms:.0f}ms limit"
        )


@dataclass
class PipelineHealthReport:
    dag_id: str
    run_ts: str
    total_tasks: int
    succeeded: int
    failed: int
    upstream_failed: int
    sla_breaches: List[SLABreach] = field(default_factory=list)
    alerts: List[str] = field(default_factory=list)

    @property
    def healthy(self) -> bool:
        critical_breaches = any(b.critical for b in self.sla_breaches)
        return self.failed == 0 and self.upstream_failed == 0 and not critical_breaches

    @property
    def success_rate(self) -> float:
        if self.total_tasks == 0:
            return 0.0
        return self.succeeded / self.total_tasks


class PipelineMonitor:
    """
    Evaluates task results against SLA definitions and generates alerts.
    """

    def __init__(self, dag_id: str, slas: Optional[List[SLADefinition]] = None):
        self.dag_id = dag_id
        self.slas: Dict[str, SLADefinition] = {s.task_id: s for s in (slas or [])}
        self._history: List[PipelineHealthReport] = []

    def evaluate(self, results: Dict[str, TaskResult]) -> PipelineHealthReport:
        run_ts = datetime.datetime.utcnow().isoformat()
        succeeded = sum(1 for r in results.values() if r.status == TaskStatus.SUCCESS)
        failed = sum(1 for r in results.values() if r.status == TaskStatus.FAILED)
        upstream_failed = sum(1 for r in results.values() if r.status == TaskStatus.UPSTREAM_FAILED)

        sla_breaches: List[SLABreach] = []
        for task_id, result in results.items():
            if task_id in self.slas and result.status == TaskStatus.SUCCESS:
                sla = self.slas[task_id]
                if result.duration_ms > sla.max_duration_ms:
                    sla_breaches.append(
                        SLABreach(task_id, result.duration_ms, sla.max_duration_ms, sla.critical)
                    )

        alerts: List[str] = []
        for breach in sla_breaches:
            alerts.append(breach.message)
        if failed > 0:
            failed_ids = [tid for tid, r in results.items() if r.status == TaskStatus.FAILED]
            alerts.append(f"ALERT: {failed} task(s) FAILED: {failed_ids}")
        if upstream_failed > 0:
            alerts.append(f"INFO: {upstream_failed} task(s) skipped due to upstream failure")

        report = PipelineHealthReport(
            dag_id=self.dag_id,
            run_ts=run_ts,
            total_tasks=len(results),
            succeeded=succeeded,
            failed=failed,
            upstream_failed=upstream_failed,
            sla_breaches=sla_breaches,
            alerts=alerts,
        )
        self._history.append(report)
        return report

    def print_report(self, report: PipelineHealthReport) -> None:
        status = "HEALTHY" if report.healthy else "DEGRADED"
        print(f"\n{'='*60}")
        print(f"Pipeline Health Report — {report.dag_id}")
        print(f"Status: {status}  |  Run: {report.run_ts}")
        print(f"Tasks: {report.total_tasks} total | "
              f"{report.succeeded} succeeded | "
              f"{report.failed} failed | "
              f"{report.upstream_failed} upstream-failed")
        print(f"Success rate: {report.success_rate:.0%}")
        if report.sla_breaches:
            print("\nSLA Breaches:")
            for b in report.sla_breaches:
                print(f"  {b.message}")
        if report.alerts:
            print("\nAlerts:")
            for a in report.alerts:
                print(f"  {a}")
        print("="*60)

    @property
    def history(self) -> List[PipelineHealthReport]:
        return self._history
