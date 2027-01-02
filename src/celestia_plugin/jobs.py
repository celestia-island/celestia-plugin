"""Job table — long-running compute work with progress and cancellation.

Engines wrap their heavy work in `JobTable.submit`; the job thread reports
progress through the handle and honours cooperative cancellation. The table
is the engine's single source of truth for `*.status` / `*.cancel` RPCs.

Each job also carries `cpu_seconds`: the PROCESS CPU-time delta over its
run window, taken in the `_run` finally block so success / failure /
cancellation are all measured. Accounts bill engine work in core-hours off
this field, so where it lands and what it measures are contract:

- **Landing**: `Job.snapshot()["cpu_seconds"]` — i.e. inside the job row
  every engine already returns from its `*.status` / `*.result` methods.
  It lives in the row, not in the engine's own result payload, so the
  number exists for failed and cancelled jobs too (they burn CPU but have
  no result).
- **What it measures**: `time.process_time()` (user + system, whole
  process) sampled at job start and in the finally block, rounded to 3
  decimals. A job still queued behind the `max_workers` semaphore when the
  clock was taken is not charged for its wait.
- **Known limit**: the sample is process-wide, so whenever more than one
  job runs at the same time the delta also contains the other jobs' CPU.
  Per-job attribution is therefore exact only when the table serializes:
  pass `max_workers=1` explicitly. The default (`max_workers=None`) is
  UNBOUNDED, not serial — a table built without the argument gets an
  approximate reading.
"""

from __future__ import annotations

import logging
import math
import threading
import time
import uuid
from dataclasses import dataclass, field
from typing import Any, Callable

log = logging.getLogger("celestia_plugin.jobs")

# A job row's `state` vocabulary — closed set, add with care.
QUEUED = "queued"
RUNNING = "running"
SUCCEEDED = "succeeded"
FAILED = "failed"
CANCELLED = "cancelled"
_TERMINAL = {SUCCEEDED, FAILED, CANCELLED}


class CancelledError(RuntimeError):
    """Raised inside a job that observed its cancellation signal."""


@dataclass
class Job:
    """One submitted job. Engines receive this as their work handle."""

    id: str
    name: str
    state: str = QUEUED
    submitted_at: float = field(default_factory=time.time)
    started_at: float | None = None
    finished_at: float | None = None
    progress: float | None = None
    progress_message: str = ""
    result: Any = None
    error: str | None = None
    # Process CPU seconds spent inside this job's run window (see module
    # docstring); `None` while queued or running.
    cpu_seconds: float | None = None
    # Owner-only bits (never serialized by `snapshot`).
    cancel_event: threading.Event = field(default_factory=threading.Event, repr=False)
    _lock: threading.Lock = field(default_factory=threading.Lock, init=False, repr=False, compare=False)

    def report_progress(self, frac: float | None, message: str = "") -> None:
        """Publish a progress step. `frac` is 0..1 or None (indeterminate)."""
        if frac is not None:
            if isinstance(frac, bool) or not isinstance(frac, (int, float)) or not math.isfinite(frac) or not 0.0 <= frac <= 1.0:
                raise ValueError(f"progress frac out of range: {frac!r}")
            frac = float(frac)
        with self._lock:
            self.progress = frac
            self.progress_message = message

    def cancelled(self) -> bool:
        return self.cancel_event.is_set()

    def check_cancelled(self) -> None:
        """Raise `CancelledError` when a cancellation was requested."""
        if self.cancelled():
            raise CancelledError("job cancelled")

    def snapshot(self) -> dict[str, Any]:
        """Wire-safe, lock-consistent view (no thread primitives)."""
        with self._lock:
            return {
                "job_id": self.id,
                "name": self.name,
                "state": self.state,
                "submitted_at": self.submitted_at,
                "started_at": self.started_at,
                "finished_at": self.finished_at,
                "progress": self.progress,
                "progress_message": self.progress_message,
                "result": self.result if self.state == SUCCEEDED else None,
                "error": self.error,
                "cpu_seconds": self.cpu_seconds,
            }


class QueueFullError(RuntimeError):
    """Raised by `submit` when the table holds `max_queued` live jobs."""


class JobTable:
    """Thread-backed job table. `max_workers` bounds concurrent RUNNING
    jobs with a semaphore (queued beyond it); `max_queued` bounds how many
    live (queued-or-running) jobs may exist before `submit` refuses — a
    token-gated engine still deserves a queue ceiling. `None` = unbounded."""

    def __init__(self, max_workers: int | None = None, max_queued: int | None = None) -> None:
        if max_workers is not None and (isinstance(max_workers, bool) or not isinstance(max_workers, int) or max_workers < 1):
            raise ValueError(f"max_workers must be >= 1 or None (unbounded), got {max_workers!r}")
        if max_queued is not None and (isinstance(max_queued, bool) or not isinstance(max_queued, int) or max_queued < 1):
            raise ValueError(f"max_queued must be >= 1 or None (unbounded), got {max_queued!r}")
        self._max_queued = max_queued
        self._lock = threading.Lock()
        self._jobs: dict[str, Job] = {}
        self._order: list[str] = []
        self._slots = threading.Semaphore(max_workers) if max_workers else None
        self._sink_lock = threading.Lock()
        self._on_event: Callable[[str, dict[str, Any]], None] | None = None

    def set_event_sink(self, sink: Callable[[str, dict[str, Any]], None] | None) -> None:
        """Receive lifecycle events as (kind, payload) — the RPC layer wires
        this to its notification ring so pollers can stream progress."""
        with self._lock:
            self._on_event = sink

    def submit(self, name: str, fn: Callable[[Job], Any]) -> Job:
        """Spawn `fn(handle)` on a daemon thread; returns the handle.

        Raises `QueueFullError` when `max_queued` live jobs are already
        held (queued or running) — refusing beats queueing work a caller
        will never live to see."""
        job = Job(id=uuid.uuid4().hex[:12], name=name)
        with self._lock:
            if self._max_queued is not None:
                live = sum(
                    1
                    for jid in self._order
                    if self._jobs[jid].state in (QUEUED, RUNNING)
                )
                if live >= self._max_queued:
                    raise QueueFullError(
                        f"job table holds {live} live jobs (max_queued={self._max_queued})"
                    )
            self._jobs[job.id] = job
            self._order.append(job.id)
        self._emit("jobs.submitted", {"job_id": job.id, "name": name})
        thread = threading.Thread(
            target=self._run, args=(job, fn), name=f"celestia-job-{job.id}", daemon=True
        )
        try:
            thread.start()
        except Exception:
            # Thread spawn failed (e.g. OS thread limit): transition job to
            # FAILED so it does not stay permanently QUEUED and wedge slots.
            with job._lock:
                job.state = FAILED
                job.error = "failed to start worker thread"
                job.finished_at = time.time()
            self._emit("jobs.failed", {"job_id": job.id, "error": job.error})
            raise
        return job

    def get(self, job_id: str) -> Job | None:
        with self._lock:
            return self._jobs.get(job_id)

    def list(self) -> list[dict[str, Any]]:
        with self._lock:
            jobs = [self._jobs[jid] for jid in self._order]
        return [job.snapshot() for job in jobs]

    def cancel(self, job_id: str) -> dict[str, Any]:
        """Request cooperative cancellation. Returns the observed state so a
        caller can tell accepted from too-late."""
        job = self.get(job_id)
        if job is None:
            return {"accepted": False, "reason": "unknown job"}
        with job._lock:
            if job.state in _TERMINAL:
                return {"accepted": False, "reason": f"already {job.state}"}
            job.cancel_event.set()
            observed = job.state
        self._emit("jobs.cancel_requested", {"job_id": job_id})
        return {"accepted": True, "state": observed}

    def _run(self, job: Job, fn: Callable[[Job], Any]) -> None:
        if self._slots is not None:
            self._slots.acquire()
        # Bound BEFORE the try: the pre-start cancellation path raises
        # straight away, and the finally must still be able to release the
        # slot. An unbound name here aborted the finally (UnboundLocalError)
        # and leaked the semaphore for the life of the process.
        cpu_started: float | None = None
        try:
            with job._lock:
                if job.cancelled():
                    raise CancelledError("cancelled before start")
                job.state = RUNNING
                job.started_at = time.time()
            # Baseline AFTER the slot: queue time is not job CPU.
            cpu_started = time.process_time()
            self._emit("jobs.started", {"job_id": job.id})
            res = fn(job)
            with job._lock:
                job.result = res
                job.state = SUCCEEDED
            self._emit("jobs.succeeded", {"job_id": job.id})
        except CancelledError as exc:
            with job._lock:
                job.state = CANCELLED
                job.error = str(exc)
            self._emit("jobs.cancelled", {"job_id": job.id})
        except Exception as exc:  # noqa: BLE001 - the table is the boundary
            err_text = f"{type(exc).__name__}: {exc}"
            with job._lock:
                job.state = FAILED
                job.error = err_text
            log.exception("job %s (%s) failed", job.id, job.name)
            self._emit("jobs.failed", {"job_id": job.id, "error": err_text})
        finally:
            cpu = round(max(0.0, time.process_time() - cpu_started), 3) if cpu_started is not None else None
            finished = time.time()
            with job._lock:
                job.finished_at = finished
                if cpu is not None:
                    job.cpu_seconds = cpu
            if self._slots is not None:
                self._slots.release()

    def _emit(self, kind: str, payload: dict[str, Any]) -> None:
        with self._lock:
            sink = self._on_event
        if sink is not None:
            try:
                sink(kind, payload)
            except Exception:  # noqa: BLE001 - a sink must never kill a job
                log.exception("event sink raised for %s", kind)
