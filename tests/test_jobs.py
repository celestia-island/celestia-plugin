"""Job table lifecycle: submit → progress → cancel/succeed/fail."""

import threading
import time

from celestia_plugin.jobs import CancelledError, JobTable


def drain(table, deadline=5.0):
    """Wait until no job is queued/running, then return all snapshots."""
    end = time.time() + deadline
    while time.time() < end:
        rows = table.list()
        if all(r["state"] in ("succeeded", "failed", "cancelled") for r in rows):
            return rows
        time.sleep(0.01)
    raise AssertionError("jobs did not settle in time")


def test_submit_success_with_result():
    table = JobTable()
    job = table.submit("add", lambda job: {"sum": 40 + 2})
    rows = drain(table)
    assert rows[0]["state"] == "succeeded"
    assert rows[0]["result"] == {"sum": 40 + 2}
    assert rows[0]["job_id"] == job.id
    assert rows[0]["finished_at"] >= rows[0]["started_at"]


def test_progress_is_visible_while_running():
    table = JobTable()
    seen = []

    def work(job):
        for frac in (0.1, 0.5, 0.9):
            job.report_progress(frac, f"step {frac}")
            seen.append((job.progress, job.progress_message))
            time.sleep(0.01)
        return "done"

    table.submit("work", work)
    drain(table)
    assert seen[0] == (0.1, "step 0.1")
    assert seen[-1] == (0.9, "step 0.9")


def test_progress_frac_range_enforced():
    table = JobTable()
    holder = {}

    def work(job):
        holder["job"] = job
        try:
            job.report_progress(1.5)
        except ValueError:
            return "rejected"
        return "accepted-bad"

    table.submit("work", work)
    drain(table)
    assert holder["job"].result == "rejected"


def test_cancel_cooperative():
    table = JobTable()
    started = threading.Event()

    def work(job):
        started.set()
        for _ in range(500):
            job.check_cancelled()
            time.sleep(0.01)
        return "never"

    job = table.submit("work", work)
    assert started.wait(5)
    ack = table.cancel(job.id)
    rows = drain(table)
    assert ack["accepted"] is True
    assert rows[0]["state"] == "cancelled"
    assert rows[0]["result"] is None


def test_cancel_unknown_and_terminal():
    table = JobTable()
    assert table.cancel("nonexistent")["accepted"] is False
    job = table.submit("quick", lambda _job: 1)
    drain(table)
    assert table.cancel(job.id)["accepted"] is False
    assert "already" in table.cancel(job.id)["reason"]


def test_failure_captures_exception():
    table = JobTable()

    def work(_job):
        raise RuntimeError("boom")

    table.submit("work", work)
    rows = drain(table)
    assert rows[0]["state"] == "failed"
    assert "RuntimeError: boom" in rows[0]["error"]


def test_max_workers_bounds_concurrency():
    table = JobTable(max_workers=1)
    running = []
    peak = []

    def work(_job):
        running.append(1)
        peak.append(len(running))
        time.sleep(0.05)
        running.pop()
        return None

    for _ in range(4):
        table.submit("w", work)
    drain(table)
    assert max(peak) == 1


def test_max_queued_bounds_live_jobs():
    import pytest

    from celestia_plugin.jobs import QueueFullError

    table = JobTable(max_workers=1, max_queued=1)
    release = threading.Event()
    table.submit("blocker", lambda _job: release.wait(5) or None)
    time.sleep(0.05)  # the blocker occupies the single live slot
    with pytest.raises(QueueFullError):
        table.submit("second", lambda _job: 1)
    release.set()
    drain(table)
    # slot freed → submits pass again
    table.submit("after", lambda _job: 1)
    drain(table)


def test_engine_server_facade_wires_max_queued():
    """The facade is the one-line entry most engine authors use — pin that
    the ceiling actually reaches the table (R2 N1: deleting the wiring
    once left the whole suite green)."""
    from celestia_plugin.engine import EngineServer

    engine = EngineServer(name="t", version="0", token="x", max_queued=3, max_workers=1)
    assert engine.jobs._max_queued == 3
    engine2 = EngineServer(name="t", version="0", token="x")
    assert engine2.jobs._max_queued is None


def test_max_queued_zero_is_rejected():
    import pytest

    with pytest.raises(ValueError):
        JobTable(max_queued=0)


def test_max_workers_zero_is_rejected():
    import pytest
    with pytest.raises(ValueError):
        JobTable(max_workers=0)


def test_event_sink_receives_lifecycle():
    events = []
    table = JobTable()
    table.set_event_sink(lambda kind, payload: events.append(kind))
    table.submit("w", lambda _job: 1)
    drain(table)
    assert "jobs.submitted" in events
    assert "jobs.started" in events
    assert "jobs.succeeded" in events


def test_snapshot_hides_result_of_failed_jobs():
    table = JobTable()

    def work(_job):
        raise ValueError("no result for you")

    table.submit("work", work)
    rows = drain(table)
    assert rows[0]["result"] is None
    assert rows[0]["error"]


def test_cancelled_error_is_caught_as_cancelled_state():
    table = JobTable()
    started = threading.Event()

    def work(job):
        started.set()
        raise CancelledError("explicit")

    table.submit("work", work)
    started.wait(5)
    rows = drain(table)
    assert rows[0]["state"] == "cancelled"


def _burn_cpu(deadline_s):
    """Spin for wall-clock `deadline_s` — pure-Python work, so this thread
    accumulates process CPU instead of sleeping through it."""
    end = time.time() + deadline_s
    while time.time() < end:
        pass


def test_cpu_seconds_is_measured_on_the_snapshot():
    """Core-hours billing reads `cpu_seconds` off the job row — a job that
    burns CPU must report it, non-negative and > 0 for a real burn."""
    table = JobTable(max_workers=1)
    table.submit("burn", lambda _job: _burn_cpu(0.05))
    rows = drain(table)
    assert rows[0]["state"] == "succeeded"
    cpu = rows[0]["cpu_seconds"]
    assert isinstance(cpu, float), rows[0]
    assert cpu > 0, rows[0]


def test_cpu_seconds_present_on_failure_and_cancel_paths():
    """All three endings go through `_run`'s finally: failed and cancelled
    jobs burned CPU too and must carry the same field."""
    table = JobTable(max_workers=1)

    def boom(_job):
        _burn_cpu(0.02)
        raise RuntimeError("boom")

    table.submit("boom", boom)

    started = threading.Event()

    def slow(job):
        started.set()
        for _ in range(500):
            job.check_cancelled()
            _burn_cpu(0.005)

    job = table.submit("slow", slow)
    assert started.wait(5)
    assert table.cancel(job.id)["accepted"] is True
    rows = drain(table)
    by_id = {r["job_id"]: r for r in rows}
    assert {by_id[r["job_id"]]["state"] for r in rows} == {"failed", "cancelled"}
    for row in rows:
        assert isinstance(row["cpu_seconds"], float), row
        assert row["cpu_seconds"] >= 0, row
    assert by_id[job.id]["state"] == "cancelled"
    assert by_id[job.id]["cpu_seconds"] > 0


def test_cpu_seconds_none_until_the_job_ends():
    """A queued/running job has no window yet — the field is None, not 0.0
    (0.0 is a measurement; None is "not yet measured"). MUT:m-zero"""
    table = JobTable(max_workers=1)
    release = threading.Event()
    job = table.submit("hold", lambda _job: release.wait(5) or None)
    deadline = time.time() + 5
    while time.time() < deadline and job.state != "running":
        time.sleep(0.01)
    assert job.cpu_seconds is None
    assert table.get(job.id).snapshot()["cpu_seconds"] is None
    release.set()
    rows = drain(table)
    assert isinstance(rows[0]["cpu_seconds"], float)


def test_cancel_of_a_queued_job_releases_the_slot():
    """R1 S0: the pre-start cancellation path raises before the CPU baseline
    is taken. When `cpu_started` was only bound inside the try, the finally
    died on UnboundLocalError, skipped `slots.release()` and leaked the
    semaphore — every later job then sat `queued` forever. Pin the release,
    not just the cancelled state."""
    table = JobTable(max_workers=1)
    gate = threading.Event()
    table.submit("holder", lambda _job: gate.wait(5))
    deadline = time.time() + 5
    while time.time() < deadline and table._slots._value != 0:
        time.sleep(0.005)
    assert table._slots._value == 0, "holder never took the single slot"

    queued = table.submit("queued", lambda _job: "never runs")
    assert queued.state == "queued"
    assert table.cancel(queued.id)["accepted"] is True
    gate.set()

    rows = drain(table)
    by_id = {r["job_id"]: r for r in rows}
    assert by_id[queued.id]["state"] == "cancelled"
    # the slot came back: a fresh job actually runs
    nxt = table.submit("after", lambda _job: "ran")
    after = {r["job_id"]: r for r in drain(table)}
    assert after[nxt.id]["state"] == "succeeded"
    assert after[nxt.id]["result"] == "ran"


def test_progress_validation_and_constructor_bool_guards():
    import pytest
    from celestia_plugin.jobs import Job

    for bad in (-0.1, 1.1, float("nan"), float("inf"), True, "0.5"):
        job = Job(id="j1", name="t")
        with pytest.raises(ValueError):
            job.report_progress(bad)  # type: ignore[arg-type]

    for bad_workers in (0, -1, True, False, 1.5):
        with pytest.raises(ValueError):
            JobTable(max_workers=bad_workers)  # type: ignore[arg-type]
    for bad_queued in (0, -1, True, False, 1.5):
        with pytest.raises(ValueError):
            JobTable(max_queued=bad_queued)  # type: ignore[arg-type]


def test_concurrent_submit_and_list_never_raise_runtime_error():
    table = JobTable(max_workers=4)
    errors: list[Exception] = []

    def reader():
        try:
            for _ in range(200):
                table.list()
        except Exception as exc:  # noqa: BLE001
            errors.append(exc)

    threads = [threading.Thread(target=reader) for _ in range(4)]
    for t in threads:
        t.start()
    for _ in range(30):
        table.submit("fast", lambda _j: "ok")
    for t in threads:
        t.join(5)
    assert errors == [], f"concurrent list() raised: {errors}"
    rows = drain(table)
    assert len(rows) == 30
    assert all(r["state"] == "succeeded" for r in rows)


def test_cancel_before_start_records_no_cpu():
    """MUT:m-pre-start — R1 S1-1: a job cancelled while it waits is never
    measured (`None`), never a fabricated 0.0. This pins the pre-start path
    only; that the wait itself is not CHARGED is pinned separately, below."""
    table = JobTable(max_workers=1)
    gate = threading.Event()
    table.submit("holder", lambda _job: gate.wait(5))
    deadline = time.time() + 5
    while time.time() < deadline and table._slots._value != 0:
        time.sleep(0.005)
    assert table._slots._value == 0, "holder never took the single slot"

    queued = table.submit("queued", lambda _job: "never runs")
    table.cancel(queued.id)
    gate.set()
    rows = drain(table)
    row = next(r for r in rows if r["job_id"] == queued.id)
    assert row["state"] == "cancelled"
    assert row["cpu_seconds"] is None, row


def test_a_job_queued_behind_a_burning_holder_is_not_charged_its_wait():
    """R1 S1-2 (threshold form): the CPU baseline is taken AFTER the
    max_workers slot, so a queued job must not inherit what the running job
    burned while it waited.

    A holds the slot with a plain continuous CPU burn (`process_time`
    busy-wait, no Event gate, no sleep) while B, doing trivial work, is
    submitted behind it. Correct order: B's reading is B's own work, well
    under 0.1 s — it must never inherit the holder's burn. MUT:m-gamma

    LIMIT (measured, disclosed): MUT:m-gamma — this is a regression guard
    for "a queued job is charged somebody else's CPU", NOT a discriminator
    for moving the baseline to just before `slots.acquire()`. `submit()` spawns
    before it returns, the waiter is already parked on the semaphore, so the
    window between a moved baseline and the acquire is ~0 and no fixture
    shape can see it (a raw-log probe and this fixture were both measured
    green under that mutation alone, MUT:m-gamma). The baseline's position is
    enforced by review of `_run`, not by a test.
    """
    table = JobTable(max_workers=1)

    def holder(_job):
        start = time.process_time()
        while time.process_time() - start < 0.6:
            pass

    a = table.submit("a", holder)
    b = table.submit("b", lambda _job: None)  # queued behind A from the start
    rows = drain(table, deadline=30)
    by_id = {r["job_id"]: r for r in rows}
    assert by_id[a.id]["cpu_seconds"] >= 0.5, by_id[a.id]   # A really burned
    b_cpu = by_id[b.id]["cpu_seconds"]
    assert isinstance(b_cpu, float), by_id[b.id]
    assert b_cpu < 0.1, (b_cpu, by_id[a.id]["cpu_seconds"])  # no inherited burn
