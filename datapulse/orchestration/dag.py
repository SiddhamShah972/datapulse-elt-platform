"""Minimal DAG executor: dependency resolution, parallelism, retries, skip-on-failure.

Deliberately dependency-free so the pipeline runs anywhere (cron, a container,
GitHub Actions). For larger estates the same tasks are wrapped by the Airflow
DAG in ``orchestration/airflow``.
"""

from __future__ import annotations

import logging
import time
import traceback
from collections.abc import Callable
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

log = logging.getLogger(__name__)


@dataclass
class Task:
    name: str
    fn: Callable[[], Any]
    deps: list[str] = field(default_factory=list)
    retries: int = 0
    retry_delay: float = 1.0


@dataclass
class TaskResult:
    name: str
    status: str = "pending"  # success | failed | skipped
    attempts: int = 0
    started_at: datetime | None = None
    finished_at: datetime | None = None
    output: Any = None
    error: str | None = None

    @property
    def duration(self) -> float:
        if self.started_at and self.finished_at:
            return round((self.finished_at - self.started_at).total_seconds(), 3)
        return 0.0


class DAG:
    def __init__(self, name: str):
        self.name = name
        self.tasks: dict[str, Task] = {}

    def add(self, task: Task) -> Task:
        if task.name in self.tasks:
            raise ValueError(f"duplicate task {task.name}")
        self.tasks[task.name] = task
        return task

    def validate(self) -> None:
        for t in self.tasks.values():
            for d in t.deps:
                if d not in self.tasks:
                    raise ValueError(f"task {t.name} depends on unknown task {d}")
        from graphlib import TopologicalSorter

        list(TopologicalSorter({n: t.deps for n, t in self.tasks.items()}).static_order())

    @staticmethod
    def _execute(task: Task) -> TaskResult:
        result = TaskResult(task.name, started_at=datetime.now(timezone.utc))
        for attempt in range(1, task.retries + 2):
            result.attempts = attempt
            try:
                result.output = task.fn()
                result.status = "success"
                result.error = None
                break
            except Exception as exc:
                result.error = f"{type(exc).__name__}: {exc}"
                if attempt <= task.retries:
                    log.warning("task %s failed (attempt %d), retrying: %s", task.name, attempt, exc)
                    time.sleep(task.retry_delay * attempt)
                else:
                    log.error("task %s failed: %s\n%s", task.name, exc, traceback.format_exc(limit=3))
                    result.status = "failed"
        result.finished_at = datetime.now(timezone.utc)
        return result

    def run(self, max_workers: int = 4, on_task_end: Callable[[TaskResult], None] | None = None) -> dict[str, TaskResult]:
        self.validate()
        results: dict[str, TaskResult] = {}
        pending = dict(self.tasks)
        running: dict[Future, str] = {}

        def finish(res: TaskResult) -> None:
            results[res.name] = res
            if on_task_end:
                on_task_end(res)

        with ThreadPoolExecutor(max_workers=max_workers, thread_name_prefix="dp") as pool:
            while pending or running:
                for name, task in list(pending.items()):
                    dep_states = [results[d].status if d in results else None for d in task.deps]
                    if any(s in ("failed", "skipped") for s in dep_states):
                        del pending[name]
                        now = datetime.now(timezone.utc)
                        finish(TaskResult(name, "skipped", 0, now, now, error="upstream task failed"))
                        continue
                    if all(s == "success" for s in dep_states):
                        del pending[name]
                        running[pool.submit(self._execute, task)] = name
                if not running:
                    continue
                done, _ = wait(list(running), return_when=FIRST_COMPLETED)
                for fut in done:
                    running.pop(fut)
                    finish(fut.result())
        return results
