"""Queue topologies and the concurrent rollback / recovery runner.

Two architectures are compared by the benchmark:

* ``shared`` / ``shared-pool2`` -- every environment's compensation jobs go
  into ONE durable queue (``shared-rollback``) consumed by one or more
  workers.  A slow/failing compensation in one environment creates
  head-of-line coupling for the other environment.
* ``per-env`` -- one durable queue per environment (``q-test``,
  ``q-staging``), each with its own worker(s).  Failure domains and
  scheduling are isolated.

Queue jobs are persisted in the ledger before dispatch and claimed
transactionally, so a crashed process leaves ``pending``/``running`` jobs
that :func:`recover_operations` can resume.  Job execution itself is the
idempotent, state-checking :meth:`Executor.execute_step`.
"""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass, field
from typing import Any

from .ids import now_ts
from .ledger import Ledger
from .model import ENV_IDS, ST_FAILED

MAX_JOB_ATTEMPTS = 4
POLL_INTERVAL_S = 0.005


@dataclass(frozen=True)
class QueueSpec:
    queue_name: str
    env_id: str | None  # None => shared by all environments
    workers: int


def topology_from_name(name: str, workers: int | None = None) -> list[QueueSpec]:
    """Build queue specs for a topology name.

    ``workers`` semantics: for shared topologies it is the total worker
    count (defaults 1 for ``shared``, 2 for ``shared-pool2``); for
    ``per-env`` it is workers PER environment queue (default 1).
    """
    if name == "shared":
        return [QueueSpec("shared-rollback", None, workers or 1)]
    if name == "shared-pool2":
        return [QueueSpec("shared-rollback", None, workers or 2)]
    if name == "per-env":
        w = workers or 1
        return [QueueSpec(f"q-{env_id}", env_id, w) for env_id in ENV_IDS]
    raise ValueError(f"unknown topology {name!r}; expected shared, shared-pool2, per-env")


def topology_name_for(specs: list[QueueSpec]) -> str:
    names = {s.queue_name for s in specs}
    if names == {"shared-rollback"}:
        return "shared-pool2" if sum(s.workers for s in specs) > 1 else "shared"
    if all(n.startswith("q-") for n in names):
        return "per-env"
    return "mixed"


@dataclass
class JobRecord:
    job_id: str
    queue_name: str
    env_id: str
    op_id: str
    step_id: str
    attempts: int
    wait_ms: float
    run_ms: float
    outcome: str


@dataclass
class QueueMetrics:
    started_at: float = field(default_factory=now_ts)
    records: list[JobRecord] = field(default_factory=list)
    retries: int = 0
    errors: int = 0

    def record(self, job: dict[str, Any], outcome: str, wait_ms: float,
               run_ms: float) -> None:
        self.records.append(JobRecord(
            job_id=job["job_id"], queue_name=job["queue_name"], env_id=job["env_id"],
            op_id=job["op_id"], step_id=job["step_id"], attempts=job["attempts"],
            wait_ms=wait_ms, run_ms=run_ms, outcome=outcome))
        if outcome == "retry":
            self.retries += 1
        if outcome == "failed":
            self.errors += 1

    @staticmethod
    def _pct(values: list[float], p: float) -> float:
        if not values:
            return 0.0
        xs = sorted(values)
        idx = min(len(xs) - 1, int(round((p / 100.0) * (len(xs) - 1))))
        return xs[idx]

    def summary(self) -> dict[str, Any]:
        waits = [r.wait_ms for r in self.records]
        runs = [r.run_ms for r in self.records]
        done = [r for r in self.records if r.outcome == "done"]
        per_env: dict[str, Any] = {}
        for env_id in ENV_IDS:
            env_recs = [r for r in self.records if r.env_id == env_id]
            if not env_recs:
                continue
            # settle time derived from durable job timestamps is added by the
            # runner via job rows; here we report execution-side aggregates.
            per_env[env_id] = {
                "jobs": len(env_recs),
                "done": sum(1 for r in env_recs if r.outcome == "done"),
                "wait_max_ms": round(max((r.wait_ms for r in env_recs), default=0.0), 3),
                "run_total_ms": round(sum(r.run_ms for r in env_recs), 3),
            }
        per_queue: dict[str, Any] = {}
        for q in sorted({r.queue_name for r in self.records}):
            qr = [r for r in self.records if r.queue_name == q]
            per_queue[q] = {
                "jobs": len(qr),
                "wait_avg_ms": round(sum(r.wait_ms for r in qr) / len(qr), 3),
                "wait_max_ms": round(max(r.wait_ms for r in qr), 3),
            }
        return {
            "started_at": self.started_at,
            "jobs_claimed": len(self.records),
            "jobs_done": sum(1 for r in self.records if r.outcome == "done"),
            "jobs_failed": sum(1 for r in self.records if r.outcome == "failed"),
            "jobs_retried": self.retries,
            "wait_avg_ms": round(sum(waits) / len(waits), 3) if waits else 0.0,
            "wait_max_ms": round(max(waits), 3) if waits else 0.0,
            "wait_p95_ms": round(self._pct(waits, 95), 3),
            "run_total_ms": round(sum(runs), 3),
            "run_max_ms": round(max(runs), 3) if runs else 0.0,
            "per_env": per_env,
            "per_queue": per_queue,
        }


class QueueRunner:
    """Threaded durable-queue consumer for one topology."""

    def __init__(self, ledger: Ledger, executor, specs: list[QueueSpec],
                 metrics: QueueMetrics | None = None, *, max_attempts: int = MAX_JOB_ATTEMPTS):
        self.ledger = ledger
        self.executor = executor
        self.specs = specs
        self.metrics = metrics or QueueMetrics()
        self.max_attempts = max_attempts
        self._stop = threading.Event()
        self._active = 0
        self._active_lock = threading.Lock()
        self._threads: list[threading.Thread] = []
        self._worker_seq = 0
        self.drain_wall_ms: float | None = None

    @property
    def queue_names(self) -> list[str]:
        return [s.queue_name for s in self.specs]

    def start(self) -> "QueueRunner":
        for spec in self.specs:
            for _ in range(spec.workers):
                self._worker_seq += 1
                wid = f"w-{spec.queue_name}-{self._worker_seq}"
                t = threading.Thread(
                    target=self._worker_loop,
                    args=([spec.queue_name], wid),
                    name=wid, daemon=True,
                )
                t.start()
                self._threads.append(t)
        return self

    def _worker_loop(self, queue_names: list[str], worker_id: str) -> None:
        from .errors import SimulatedCrash

        while not self._stop.is_set():
            job = self.ledger.claim_next(queue_names, worker_id=worker_id)
            if job is None:
                time.sleep(POLL_INTERVAL_S)
                continue
            with self._active_lock:
                self._active += 1
            t0 = now_ts()
            wait_ms = max(0.0, (job["dequeued_at"] - job["enqueued_at"]) * 1000.0)
            try:
                self.executor.execute_step(job["step_id"])
                self.ledger.complete_job(job["job_id"], "done")
                run_ms = (now_ts() - t0) * 1000.0
                self.metrics.record(job, "done", wait_ms, run_ms)
                self.executor.recompute_op(job["op_id"])
            except SimulatedCrash:
                # In-process crash injection: stop the worker; the caller
                # simulates process death by discarding the runner and opening
                # a fresh executor for recovery.
                return
            except Exception as exc:  # noqa: BLE001 - worker must survive
                run_ms = (now_ts() - t0) * 1000.0
                attempts = int(job.get("attempts") or 1)
                err = f"{type(exc).__name__}: {exc}"
                if attempts >= self.max_attempts:
                    self.ledger.complete_job(job["job_id"], "failed", error=err)
                    self.ledger.mark_step_status(job["step_id"], ST_FAILED, error=err)
                    self.metrics.record(job, "failed", wait_ms, run_ms)
                    self.executor.recompute_op(job["op_id"])
                else:
                    self.ledger.requeue_job(job["job_id"], err)
                    self.metrics.record(job, "retry", wait_ms, run_ms)
                    time.sleep(min(0.02 * attempts, 0.1))
            finally:
                with self._active_lock:
                    self._active -= 1

    def drain(self, timeout_s: float = 180.0) -> QueueMetrics:
        """Wait until every job is terminal and no worker is active."""
        deadline = now_ts() + timeout_s
        t_start = now_ts()
        while now_ts() < deadline:
            pending = self.ledger.count_jobs(self.queue_names, ("pending", "running"))
            with self._active_lock:
                active = self._active
            if pending == 0 and active == 0:
                # Give workers a moment to finish bookkeeping.
                time.sleep(0.02)
                pending = self.ledger.count_jobs(self.queue_names, ("pending", "running"))
                with self._active_lock:
                    active = self._active
                if pending == 0 and active == 0:
                    break
            time.sleep(POLL_INTERVAL_S)
        self.drain_wall_ms = (now_ts() - t_start) * 1000.0
        self._stop.set()
        for t in self._threads:
            t.join(timeout=10)
        return self.metrics

    def env_settle_times(self, started_at: float) -> dict[str, dict[str, float]]:
        """Compute per-environment first-dequeue / last-finish from job rows."""
        out: dict[str, dict[str, float]] = {}
        for env_id in ENV_IDS:
            jobs = [j for j in self.ledger.list_jobs() if j["env_id"] == env_id]
            if not jobs:
                continue
            dequeued = [j["dequeued_at"] for j in jobs if j["dequeued_at"]]
            finished = [j["finished_at"] for j in jobs if j["finished_at"]
                        and j["status"] == "done"]
            out[env_id] = {
                "first_start_ms": round((min(dequeued) - started_at) * 1000, 3)
                if dequeued else None,
                "settle_ms": round((max(finished) - started_at) * 1000, 3)
                if finished else None,
                "total_jobs": len(jobs),
                "done_jobs": sum(1 for j in jobs if j["status"] == "done"),
            }
        return out


def enqueue_rollback_jobs(
    ledger: Ledger,
    plans: list[dict[str, Any]],
    specs: list[QueueSpec],
    *,
    interleave: bool = True,
) -> list[str]:
    """Persist queue jobs for rollback plans.

    With ``interleave=True`` jobs are enqueued round-robin by step seq across
    environments, so a shared queue sees the two environments' steps
    interleaved (the order in which a single shared dispatcher picks them).
    """
    queue_for_env = {s.env_id: s.queue_name for s in specs if s.env_id is not None}
    shared_names = [s.queue_name for s in specs if s.env_id is None]

    def queue_name_for(env_id: str) -> str:
        if env_id in queue_for_env:
            return queue_for_env[env_id]
        return shared_names[0]

    # index steps per env by seq
    by_env: dict[str, list[dict[str, Any]]] = {}
    for plan in plans:
        op = plan["op"]
        by_env[op["env_id"]] = sorted(plan["steps"], key=lambda s: s["seq"])

    job_ids: list[str] = []
    if interleave:
        max_seq = max((len(steps) for steps in by_env.values()), default=0)
        order_envs = list(by_env.keys())
        for seq in range(max_seq):
            for env_id in order_envs:
                steps = by_env[env_id]
                if seq >= len(steps):
                    continue
                step = steps[seq]
                job_id = f"job_{step['step_id']}"
                ledger.enqueue_job(
                    job_id=job_id, queue_name=queue_name_for(env_id),
                    env_id=env_id, op_id=step["op_id"], step_id=step["step_id"],
                    idempotency_key=f"job:{step['step_id']}",
                )
                job_ids.append(job_id)
    else:
        for env_id, steps in by_env.items():
            for step in steps:
                job_id = f"job_{step['step_id']}"
                ledger.enqueue_job(
                    job_id=job_id, queue_name=queue_name_for(env_id),
                    env_id=env_id, op_id=step["op_id"], step_id=step["step_id"],
                    idempotency_key=f"job:{step['step_id']}",
                )
                job_ids.append(job_id)
    return job_ids


def recover_operations(
    executor,
    topology: str = "per-env",
    *,
    workers: int | None = None,
    env_filter: str | None = None,
    drain_timeout_s: float = 180.0,
) -> dict[str, Any]:
    """Crash recovery: re-queue in-flight jobs, backfill missing jobs, drain.

    Returns a structured report with queue metrics, executor reconciliation
    counters and per-environment settle times.
    """
    started_at = now_ts()
    specs = topology_from_name(topology, workers)
    queue_names = [s.queue_name for s in specs]

    reset_count = executor.ledger.reset_running_jobs(queue_names)

    # Backfill jobs for any unfinished step that has no queue job yet.
    backfilled = 0
    for op in executor.ledger.pending_ops():
        if env_filter and op["env_id"] != env_filter:
            continue
        for step in executor.ledger.list_unfinished_steps(op["op_id"]):
            existing = executor.ledger._query_one(  # noqa: SLF001
                "SELECT 1 FROM queue_jobs WHERE step_id=?", (step["step_id"],))
            if existing is not None:
                continue
            qname = next(
                (s.queue_name for s in specs if s.env_id == op["env_id"]),
                queue_names[0],
            )
            executor.ledger.enqueue_job(
                job_id=f"job_{step['step_id']}", queue_name=qname,
                env_id=op["env_id"], op_id=op["op_id"], step_id=step["step_id"],
                idempotency_key=f"job:{step['step_id']}",
            )
            backfilled += 1

    runner = QueueRunner(executor.ledger, executor, specs)
    runner.start()
    metrics = runner.drain(timeout_s=drain_timeout_s)

    # Recompute operation terminal statuses.
    for op in executor.ledger.pending_ops():
        if env_filter and op["env_id"] != env_filter:
            continue
        executor.recompute_op(op["op_id"])

    summary = metrics.summary()
    settle = runner.env_settle_times(started_at)
    return {
        "topology": topology_name_for(specs),
        "topology_requested": topology,
        "queue_names": queue_names,
        "recovery_wall_ms": round((now_ts() - started_at) * 1000.0, 3),
        "drain_wall_ms": runner.drain_wall_ms,
        "reset_running_jobs": reset_count,
        "backfilled_jobs": backfilled,
        "executor_stats": dict(executor.stats),
        "metrics": summary,
        "env_settle": settle,
        "started_at": started_at,
    }
