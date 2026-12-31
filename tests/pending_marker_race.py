"""Coordinate two cleaner processes and two retry publishers at real lock/link boundaries."""
import argparse
from contextlib import ExitStack
import errno
import fcntl
import json
from multiprocessing import get_context
import os
from pathlib import Path
import signal
from time import monotonic_ns
from unittest.mock import patch

from recon import capture_staging as staging
from recon import recovery_point as recovery
from recon.distinct_close_drill import EVIDENCE
from marker_unlink_drill import run


def pause_before_rename(args, staged):
    rename = Path.rename

    def stop(path, dest):
        if path.name == staging.PENDING_MARKER and dest.name == ".capture-target":
            assert path.read_bytes() == os.fsencode(args[-1].name)
            staged.set()
            signal.pause()
            raise AssertionError("paused publisher resumed")
        return rename(path, dest)

    with patch.object(Path, "rename", stop):
        recovery.capture(*args)


def clean(target, blocked, contender_done, results):
    flock, unlink = fcntl.flock, Path.unlink
    parent = target.parent.stat()

    def observe_lock(fd, operation):
        if operation == fcntl.LOCK_EX and not blocked.is_set() and os.path.samestat(parent, os.fstat(fd)):
            try:
                flock(fd, operation | fcntl.LOCK_NB)
            except BlockingIOError:
                blocked.set()
            else:
                raise AssertionError("parent lock was free while publisher was paused")
        return flock(fd, operation)

    def yield_to_contender(path, *args, **kwargs):
        if path.name == staging.PENDING_MARKER and not contender_done.wait(60):
            raise TimeoutError("contender did not observe the winning lease")
        return unlink(path, *args, **kwargs)

    with patch.object(fcntl, "flock", observe_lock), patch.object(Path, "unlink", yield_to_contender):
        counts = staging.clean_stages(target)
    if counts["active"] == 1:
        contender_done.set()
    results.put(counts)


def publish_retry(args, ready_to_link, results):
    target = args[-1]
    link = os.link

    def synchronize(src, dst, *params, **kwargs):
        if dst == target:
            ready_to_link.wait(timeout=90)
        return link(src, dst, *params, **kwargs)

    with patch.object(os, "link", synchronize):
        try:
            receipt = recovery.capture(*args)
        except FileExistsError as exc:
            if exc.errno != errno.EEXIST or Path(exc.filename2) != target:
                raise
            results.put(("duplicate", None))
        else:
            results.put(("published", receipt))


def start(ctx, stack, worker, args):
    process = ctx.Process(target=worker, args=args)
    process.start()

    def stop():
        if process.is_alive():
            process.kill()
        process.join()
        process.close()

    stack.callback(stop)
    return process


def finish(process, expected=0):
    process.join(90)
    if process.is_alive() or process.exitcode != expected:
        raise AssertionError(f"{process.name}: expected exit {expected}, observed {process.exitcode}")


def trial(folder, registry, request, pins, target, baseline):
    ctx = get_context("spawn")
    target.parent.mkdir()
    args = (folder, EVIDENCE / "statements", registry, target)
    other = target.with_name(staging.stage_prefix(target.with_name("other.zip")) + "0" * 32)
    other.mkdir()
    witness = other / "keep"
    witness.write_bytes(b"other destination")
    with ExitStack() as stack:
        staged = ctx.Event()
        original = start(ctx, stack, pause_before_rename, (args, staged))
        assert staged.wait(60), "publisher missed pending rename"
        stage, = target.parent.glob(staging.stage_prefix(target) + "*")
        assert [entry.name for entry in stage.iterdir()] == [staging.PENDING_MARKER]
        assert not target.exists()
        blocked = [ctx.Event(), ctx.Event()]
        contender_done, scans = ctx.Event(), ctx.Queue()
        cleaners = [start(ctx, stack, clean, (target, gate, contender_done, scans)) for gate in blocked]
        assert all(gate.wait(60) for gate in blocked), "both cleaners must encounter the occupied parent lock"
        begin = monotonic_ns()
        original.kill()
        finish(original, -signal.SIGKILL)
        for cleaner in cleaners:
            finish(cleaner)
        cleanup_ms = (monotonic_ns() - begin) / 1e6
        counts = sorted([scans.get(timeout=5) for _ in cleaners], key=lambda result: result["retired"])
        assert counts == [dict(active=1, retired=0, unrecognized=0),
                          dict(active=0, retired=1, unrecognized=0)]
        assert not stage.exists() and not target.exists()
        assert staging.clean_stages(target) == dict(active=0, retired=0, unrecognized=0)
        barrier, outcomes = ctx.Barrier(2), ctx.Queue()
        retries = [start(ctx, stack, publish_retry, (args, barrier, outcomes)) for _ in range(2)]
        for process in retries:
            finish(process)
        outcomes_by_name = dict(outcomes.get(timeout=5) for _ in retries)
        assert set(outcomes_by_name) == {"published", "duplicate"}
        assert witness.read_bytes() == b"other destination"
        assert not list(target.parent.glob(staging.stage_prefix(target) + "*"))
    receipt = outcomes_by_name["published"]
    assert receipt == recovery.recover_receipt(target, request)
    replay = recovery.replay(target, receipt, pins["combined"], "2026-01-01T00:09:00Z")
    balances = replay["selected"]["deposits_minor_by_currency"]
    assert balances == {"EUR": 3724902, "USD": 3360135}
    return dict(blocked_cleaners=len(blocked), cleaner_results=counts, cleanup_ms=round(cleanup_ms, 3),
                retry_outcomes=sorted(outcomes_by_name), archive_sha256=receipt["archive"],
                files_verified=len(request["files"]), balances_minor=balances)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    parser.add_argument("--trials", type=int, default=3)
    args = parser.parse_args()
    if args.trials < 1:
        parser.error("--trials must be positive")
    rows = [run(args.folder, None, trial) for _ in range(args.trials)]
    print(json.dumps(dict(inventory=rows[0]["inventory"],
                          trials=[row["pairs"][0]["new"] for row in rows]), indent=2))
