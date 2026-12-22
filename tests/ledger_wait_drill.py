"""Measure guarded capture while a separate process owns the synthetic ledger lock."""
from argparse import ArgumentParser
from contextlib import contextmanager
import fcntl
import json
from multiprocessing import get_context
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter_ns
from unittest.mock import patch

from recon import recovery_point
from recon.authority import read_journal
from recon.authority_store import publish
from recon.distinct_close_drill import EVIDENCE
from recon.issuer_policy import checkpoint_sha256
from recon.store import writer_lock


def hold(database, ready, release):
    with writer_lock(database):
        ready.set()
        if not release.wait(30):
            raise TimeoutError("writer release gate")


@contextmanager
def external_writer(database):
    ctx = get_context("spawn")
    ready, release = ctx.Event(), ctx.Event()
    worker = ctx.Process(target=hold, args=(database, ready, release))
    worker.start()
    try:
        assert ready.wait(15), "writer failed to acquire ledger"
        yield release
    finally:
        release.set()
        worker.join(15)
        if worker.is_alive():
            worker.terminate()
            worker.join()
        assert worker.exitcode == 0, "writer failed to release ledger"


def run(folder):
    database = folder / "ledger.duckdb"
    pins = read_journal(EVIDENCE / "fork-pins.json")
    decisions = read_journal(EVIDENCE / "fork-controls.json")["decisions"]
    heads = {d["sha256"]: d for d in decisions.values()}
    journal = read_journal(EVIDENCE / "authority-journal.json")
    books = EVIDENCE / "statements"
    with TemporaryDirectory() as tmp:
        registry = Path(tmp) / "registry.sqlite"
        archive = Path(tmp) / "guarded.zip"
        publish(registry, pins["inventory"], heads, journal, checkpoint_sha256(journal))
        request = recovery_point.acknowledge(folder, books, registry, ledger_wait_ms=0)
        samples = []
        with external_writer(database) as release:
            for budget in (0, 100):
                for _ in range(3):
                    start = perf_counter_ns()
                    try:
                        recovery_point.capture_requested(folder, books, registry, archive, request,
                                                         ledger_wait_ms=budget)
                    except TimeoutError as error:
                        elapsed = perf_counter_ns() - start
                        assert str(error) == "ledger_lock_timeout"
                    else:
                        raise AssertionError("capture passed a held lock")
                    assert elapsed >= budget * 1_000_000
                    assert not archive.exists()
                    samples.append(dict(budget_ms=budget, elapsed_ms=round(elapsed / 1_000_000, 3)))

            # Release only after the real nonblocking syscall reports contention.
            # This makes the wait-then-acquire check independent of process startup.
            flock = fcntl.flock
            def release_on_contention(lock, flags):
                try:
                    return flock(lock, flags)
                except BlockingIOError:
                    release.set()
                    raise

            with patch("recon.store.fcntl.flock", release_on_contention):
                same = recovery_point.acknowledge(folder, books, registry, ledger_wait_ms=2000)
            assert release.is_set() and same == request
        point = recovery_point.capture_requested(folder, books, registry, archive, request, ledger_wait_ms=0)
        report = recovery_point.replay(archive, point, pins["combined"], "2026-01-01T00:09:00Z")
        amounts = report["selected"]["deposits_minor_by_currency"]
        assert amounts == {"EUR": 3724902, "USD": 3360135}
        return dict(files_checked=len(request["files"]), held_writer_capture_attempts=samples,
                    archives_after_timeouts=0, early_release_acknowledged=True,
                    retry_archive_bytes=archive.stat().st_size, restored_deposits_minor=amounts)


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    print(json.dumps(run(parser.parse_args().folder), indent=2))
