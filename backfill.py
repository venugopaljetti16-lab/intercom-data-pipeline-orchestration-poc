"""
Backfill Engine
Executes a DAG over a range of historical dates (partition-by-date pattern).
"""
from __future__ import annotations

import datetime
from dataclasses import dataclass
from typing import Callable, Dict, List, Optional

from dag_engine import DAG, DAGRunner, TaskResult, TaskStatus


@dataclass
class BackfillRun:
    partition_date: datetime.date
    results: Dict[str, TaskResult]

    @property
    def succeeded(self) -> bool:
        return all(r.status == TaskStatus.SUCCESS for r in self.results.values())

    @property
    def failed_tasks(self) -> List[str]:
        return [tid for tid, r in self.results.items() if r.status == TaskStatus.FAILED]


class BackfillEngine:
    """
    Re-runs a DAG over a historical date range.
    Supports skip-on-success (idempotent re-runs) and failure isolation.
    """

    def __init__(
        self,
        dag_factory: Callable[[datetime.date], DAG],
        skip_succeeded: bool = True,
    ):
        """
        dag_factory: callable(partition_date) -> DAG
            Returns a configured DAG for the given partition date.
        skip_succeeded: if True, skip partitions that already have all tasks succeeded.
        """
        self._dag_factory = dag_factory
        self._skip_succeeded = skip_succeeded
        self._runs: List[BackfillRun] = []

    def run(
        self,
        start_date: datetime.date,
        end_date: datetime.date,
        already_succeeded: Optional[List[datetime.date]] = None,
    ) -> List[BackfillRun]:
        """
        Execute DAG for each date in [start_date, end_date] inclusive.
        Returns a list of BackfillRun results.
        """
        succeeded_set = set(already_succeeded or [])
        current = start_date
        results: List[BackfillRun] = []

        while current <= end_date:
            if self._skip_succeeded and current in succeeded_set:
                print(f"  [SKIP] {current} — already succeeded")
                current += datetime.timedelta(days=1)
                continue

            print(f"  [RUN] Backfill partition: {current}")
            dag = self._dag_factory(current)
            runner = DAGRunner(dag)
            task_results = runner.run()
            run = BackfillRun(partition_date=current, results=task_results)
            results.append(run)
            self._runs.append(run)

            if run.succeeded:
                print(f"  [OK]  {current} — all tasks succeeded")
            else:
                print(f"  [FAIL] {current} — failed tasks: {run.failed_tasks}")

            current += datetime.timedelta(days=1)

        return results

    def summary(self) -> dict:
        total = len(self._runs)
        succeeded = sum(1 for r in self._runs if r.succeeded)
        failed = total - succeeded
        failed_dates = [str(r.partition_date) for r in self._runs if not r.succeeded]
        return {
            "total_partitions": total,
            "succeeded": succeeded,
            "failed": failed,
            "failed_dates": failed_dates,
            "success_rate": succeeded / total if total else 0.0,
        }
