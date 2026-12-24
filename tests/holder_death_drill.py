"""Kill a process holding both capture reservations, then race two recovery attempts."""
from argparse import ArgumentParser
from contextlib import closing
import json
from multiprocessing import get_context
from pathlib import Path
import signal
import sqlite3
from tempfile import TemporaryDirectory
from time import monotonic_ns
from unittest.mock import patch
from zipfile import ZipFile

from recon import recovery_point as recovery
from recon.authority import read_journal
from recon.authority_store import publish
from recon.distinct_close_drill import EVIDENCE
from recon.issuer_policy import checkpoint_sha256


def hold(args, acquired):
    def pause(*_):
        acquired.set()
        signal.pause()
        raise AssertionError("holder resumed unexpectedly")

    with patch.object(recovery, "boundary", pause):
        recovery.capture_requested(*args)


def retry(args, ready, release, results):
    try:
        recovery.capture_requested(*args, reservation_wait_ms=0)
    except TimeoutError as error:
        assert str(error) == "ledger_lock_timeout"
    else:
        raise AssertionError("holder did not block competing capture")
    ready.set()
    assert release.wait(30)
    try:
        point = recovery.capture_requested(*args, reservation_wait_ms=10_000)
    except FileExistsError:
        results.put(("exists", None))
    else:
        results.put(("published", point))


def trial(args, pins):
    folder, books, registry, archive, request = args
    ctx = get_context("spawn")
    acquired, release = ctx.Event(), ctx.Event()
    ready = [ctx.Event() for _ in range(2)]
    results = ctx.Queue()
    holder = ctx.Process(target=hold, args=(args, acquired))
    processes = []
    try:
        holder.start()
        processes.append(holder)
        assert acquired.wait(30)
        with closing(sqlite3.connect(registry, timeout=0)) as probe:
            try:
                probe.execute("BEGIN IMMEDIATE")
            except sqlite3.OperationalError as error:
                assert error.sqlite_errorcode == sqlite3.SQLITE_BUSY
            else:
                raise AssertionError("registry write reservation was free")
        for observed in ready:
            worker = ctx.Process(target=retry, args=(args, observed, release, results))
            worker.start()
            processes.append(worker)
        assert all(event.wait(30) for event in ready)
        holder.kill()
        holder.join(10)
        assert holder.exitcode == -signal.SIGKILL and not archive.exists()
        start = monotonic_ns()
        release.set()
        outcomes = [results.get(timeout=30) for _ in ready]
        elapsed_ms = (monotonic_ns() - start) / 1_000_000
        for worker in processes[1:]:
            worker.join(10)
            assert worker.exitcode == 0
    finally:
        for process in processes:
            if process.is_alive():
                process.kill()
            process.join()
        results.close()
        results.join_thread()

    assert sorted(status for status, _ in outcomes) == ["exists", "published"]
    assert list(archive.parent.iterdir()) == [archive]
    point = next(receipt for _, receipt in outcomes if receipt is not None)
    assert recovery.acknowledge(folder, books, registry) == request
    with ZipFile(archive) as bundle:
        for name, expected in request["files"].items():
            with bundle.open(name) as member:
                assert recovery.digest(member) == expected
    report = recovery.replay(archive, point, pins["combined"], "2026-01-01T00:09:00Z")
    amounts = report["selected"]["deposits_minor_by_currency"]
    assert amounts == {"EUR": 3724902, "USD": 3360135}
    return dict(retry_ms=round(elapsed_ms, 3), outcomes=sorted(status for status, _ in outcomes),
                holder_exitcode=holder.exitcode, ledger_timeouts=len(ready), registry_busy=True,
                archive_bytes=archive.stat().st_size, verified_files=len(request["files"]),
                restored_deposits_minor=amounts)


def run(folder):
    pins = read_journal(EVIDENCE / "fork-pins.json")
    heads = {d["sha256"]: d for d in read_journal(EVIDENCE / "fork-controls.json")["decisions"].values()}
    journal = read_journal(EVIDENCE / "authority-journal.json")
    books = EVIDENCE / "statements"
    samples = []
    with TemporaryDirectory() as temp:
        registry = Path(temp) / "authority.sqlite"
        publish(registry, pins["inventory"], heads, journal, checkpoint_sha256(journal))
        request = recovery.acknowledge(folder, books, registry)
        for i in range(3):
            target = Path(temp) / str(i)
            target.mkdir()
            samples.append(trial((folder, books, registry, target / "recovery.zip", request), pins))
    return dict(pinned_inventory=pins["inventory"], trials=samples)


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    print(json.dumps(run(parser.parse_args().folder), indent=2))
