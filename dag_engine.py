"""
DAG Orchestration Engine
Airflow-inspired task dependency graph with retry logic and backfill support.
"""
from __future__ import annotations

import time
from dataclasses import dataclass, field
from enum import Enum
from typing import Callable, Dict, List, Optional, Set
import logging

logger = logging.getLogger(__name__)


class TaskStatus(Enum):
    PENDING = "pending"
    RUNNING = "running"
    SUCCESS = "success"
    FAILED = "failed"
    SKIPPED = "skipped"
    UPSTREAM_FAILED = "upstream_failed"


class TriggerRule(Enum):
    ALL_SUCCESS = "all_success"   # default — all upstream tasks must succeed
    ALL_DONE = "all_done"         # trigger regardless of upstream success/failure
    ONE_SUCCESS = "one_success"   # at least one upstream must succeed


@dataclass
class TaskResult:
    task_id: str
    status: TaskStatus
    attempt: int
    duration_ms: float
    error: Optional[str] = None
    output: Optional[dict] = None


@dataclass
class Task:
    task_id: str
    callable: Callable
    upstream_ids: List[str] = field(default_factory=list)
    retries: int = 1
    retry_delay_s: float = 0.1
    trigger_rule: TriggerRule = TriggerRule.ALL_SUCCESS

    def run(self) -> dict:
        return self.callable()


class DAGValidationError(Exception):
    pass


class DAG:
    """
    Directed Acyclic Graph of tasks.
    Supports dependency validation, topological sort, and execution with retry.
    """

    def __init__(self, dag_id: str, description: str = ""):
        self.dag_id = dag_id
        self.description = description
        self._tasks: Dict[str, Task] = {}

    def add_task(self, task: Task) -> "DAG":
        if task.task_id in self._tasks:
            raise DAGValidationError(f"Duplicate task_id: {task.task_id}")
        self._tasks[task.task_id] = task
        return self

    def validate(self) -> None:
        """Validate all upstream references exist and graph is acyclic."""
        for task in self._tasks.values():
            for uid in task.upstream_ids:
                if uid not in self._tasks:
                    raise DAGValidationError(
                        f"Task '{task.task_id}' references unknown upstream '{uid}'"
                    )
        # Cycle detection via DFS
        visited: Set[str] = set()
        in_stack: Set[str] = set()

        def dfs(node: str) -> None:
            visited.add(node)
            in_stack.add(node)
            for upstream in self._tasks[node].upstream_ids:
                if upstream not in visited:
                    dfs(upstream)
                elif upstream in in_stack:
                    raise DAGValidationError(
                        f"Cycle detected involving task '{upstream}'"
                    )
            in_stack.discard(node)

        for task_id in self._tasks:
            if task_id not in visited:
                dfs(task_id)

    def topological_order(self) -> List[str]:
        """Return tasks in a valid execution order (Kahn's algorithm)."""
        in_degree: Dict[str, int] = {tid: 0 for tid in self._tasks}
        for task in self._tasks.values():
            for uid in task.upstream_ids:
                in_degree[task.task_id] += 1

        queue = [tid for tid, deg in in_degree.items() if deg == 0]
        order: List[str] = []
        # Build adjacency (downstream map)
        downstream: Dict[str, List[str]] = {tid: [] for tid in self._tasks}
        for task in self._tasks.values():
            for uid in task.upstream_ids:
                downstream[uid].append(task.task_id)

        while queue:
            current = queue.pop(0)
            order.append(current)
            for child in downstream[current]:
                in_degree[child] -= 1
                if in_degree[child] == 0:
                    queue.append(child)

        if len(order) != len(self._tasks):
            raise DAGValidationError("Could not produce full topological order — cycle exists")
        return order

    @property
    def tasks(self) -> Dict[str, Task]:
        return self._tasks


class DAGRunner:
    """
    Executes a DAG sequentially in topological order.
    Handles retry logic and upstream-failure propagation.
    """

    def __init__(self, dag: DAG):
        dag.validate()
        self.dag = dag
        self._results: Dict[str, TaskResult] = {}

    def _upstream_satisfied(self, task: Task) -> bool:
        rule = task.trigger_rule
        upstream_statuses = [
            self._results[uid].status for uid in task.upstream_ids if uid in self._results
        ]
        if rule == TriggerRule.ALL_SUCCESS:
            return all(s == TaskStatus.SUCCESS for s in upstream_statuses)
        elif rule == TriggerRule.ALL_DONE:
            return len(upstream_statuses) == len(task.upstream_ids)
        elif rule == TriggerRule.ONE_SUCCESS:
            return any(s == TaskStatus.SUCCESS for s in upstream_statuses)
        return True

    def _upstream_failed(self, task: Task) -> bool:
        if task.trigger_rule in (TriggerRule.ALL_SUCCESS, TriggerRule.ONE_SUCCESS):
            return any(
                self._results.get(uid, TaskResult(uid, TaskStatus.PENDING, 0, 0)).status
                in (TaskStatus.FAILED, TaskStatus.UPSTREAM_FAILED)
                for uid in task.upstream_ids
            )
        return False

    def run(self) -> Dict[str, TaskResult]:
        order = self.dag.topological_order()
        logger.info("DAG %s execution order: %s", self.dag.dag_id, order)

        for task_id in order:
            task = self.dag.tasks[task_id]

            # Check upstream conditions
            if task.upstream_ids and self._upstream_failed(task):
                logger.warning("Task %s skipped — upstream failure", task_id)
                self._results[task_id] = TaskResult(
                    task_id, TaskStatus.UPSTREAM_FAILED, 0, 0.0,
                    error="upstream task failed"
                )
                continue

            # Execute with retry
            last_error: Optional[str] = None
            for attempt in range(1, task.retries + 2):  # retries + initial attempt
                start = time.monotonic()
                try:
                    output = task.run()
                    duration_ms = (time.monotonic() - start) * 1000
                    self._results[task_id] = TaskResult(
                        task_id, TaskStatus.SUCCESS, attempt, duration_ms, output=output
                    )
                    logger.info("Task %s SUCCESS (attempt %d, %.1fms)", task_id, attempt, duration_ms)
                    break
                except Exception as exc:
                    duration_ms = (time.monotonic() - start) * 1000
                    last_error = str(exc)
                    logger.warning(
                        "Task %s FAILED attempt %d/%d: %s",
                        task_id, attempt, task.retries + 1, last_error
                    )
                    if attempt <= task.retries:
                        time.sleep(task.retry_delay_s)
            else:
                self._results[task_id] = TaskResult(
                    task_id, TaskStatus.FAILED,
                    task.retries + 1,
                    duration_ms,
                    error=last_error
                )
                logger.error("Task %s FAILED after all retries: %s", task_id, last_error)

        return self._results

    @property
    def results(self) -> Dict[str, TaskResult]:
        return self._results
