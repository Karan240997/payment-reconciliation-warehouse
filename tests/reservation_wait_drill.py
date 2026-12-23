"""Replay guarded recovery with two contended acquisition stages under one deadline."""
from argparse import ArgumentParser
from contextlib import closing
import fcntl
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
from threading import Timer
from time import monotonic_ns
from unittest.mock import patch

from ledger_wait_drill import external_writer
from recon import recovery_point
from recon.authority import read_journal
from recon.authority_store import publish
from recon.distinct_close_drill import EVIDENCE
from recon.issuer_policy import checkpoint_sha256


def run(folder):
    pins = read_journal(EVIDENCE / "fork-pins.json")
    decisions = read_journal(EVIDENCE / "fork-controls.json")["decisions"]
    heads = {d["sha256"]: d for d in decisions.values()}
    journal = read_journal(EVIDENCE / "authority-journal.json")
    books = EVIDENCE / "statements"
    with TemporaryDirectory() as tmp:
        registry = Path(tmp) / "registry.sqlite"
        archive = Path(tmp) / "guarded.zip"
        publish(registry, pins["inventory"], heads, journal, checkpoint_sha256(journal))
        request = recovery_point.acknowledge(folder, books, registry, reservation_wait_ms=0)
        samples = []

        def reject(budget, expected):
            start = monotonic_ns()
            try:
                recovery_point.capture_requested(folder, books, registry, archive, request,
                                                 reservation_wait_ms=budget)
            except TimeoutError as error:
                assert str(error) == expected
            else:
                raise AssertionError("capture passed a held reservation")
            elapsed = (monotonic_ns() - start) / 1_000_000
            assert elapsed >= budget and not archive.exists()
            sample = dict(budget_ms=budget, elapsed_ms=round(elapsed, 3), reason=expected)
            samples.append(sample)
            return sample

        ledger = folder / "ledger.duckdb"
        with external_writer(ledger):
            reject(0, "ledger_lock_timeout")
        with closing(sqlite3.connect(registry)) as publisher:
            publisher.execute("BEGIN IMMEDIATE")
            reject(0, "registry_lock_timeout")
            for _ in range(3):
                with external_writer(ledger) as release:
                    timer = Timer(0.06, release.set)
                    armed = False
                    times = []
                    flock = fcntl.flock
                    reserve = recovery_point.reserve_publisher

                    def watch_ledger(lock, flags):
                        nonlocal armed
                        try:
                            return flock(lock, flags)
                        except BlockingIOError:
                            if not armed:
                                timer.start()
                                armed = True
                            raise

                    def watch_registry(db, deadline):
                        times.append((deadline - monotonic_ns()) / 1_000_000)
                        return reserve(db, deadline)

                    with patch("recon.store.fcntl.flock", watch_ledger), \
                         patch.object(recovery_point, "reserve_publisher", watch_registry):
                        sample = reject(150, "registry_lock_timeout")
                    timer.join()
                    assert armed and len(times) == 1 and 0 < times[0] <= 90
                    sample["remaining_at_registry_ms"] = round(times[0], 3)
        point = recovery_point.capture_requested(folder, books, registry, archive, request,
                                                reservation_wait_ms=0)
        report = recovery_point.replay(archive, point, pins["combined"], "2026-01-01T00:09:00Z")
        amounts = report["selected"]["deposits_minor_by_currency"]
        assert amounts == {"EUR": 3724902, "USD": 3360135}
        return dict(samples=samples, archives_after_timeouts=0, retry_files=len(request["files"]),
                    restored_deposits_minor=amounts, pinned_inventory=point["inventory"])


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    print(json.dumps(run(parser.parse_args().folder), indent=2))
