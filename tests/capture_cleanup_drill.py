"""Interrupt after publication and recover stages with a second publisher alive."""
import argparse
import json
from multiprocessing import get_context
import os
from pathlib import Path
import signal
from tempfile import TemporaryDirectory
from time import monotonic_ns
from unittest.mock import patch

from recon import recovery_point as recovery
from recon.authority import read_journal
from recon.authority_store import publish
from recon.capture_staging import stage_prefix
from recon.distinct_close_drill import EVIDENCE
from recon.issuer_policy import checkpoint_sha256
from lost_receipt_drill import publish_and_stop


def live_publisher(args, ready, release):
    original = recovery.authority_restore.receipt

    def paused(registry):
        ready.set()
        if not release.wait(45):
            raise RuntimeError("live publisher gate expired")
        return original(registry)

    with patch.object(recovery.authority_restore, "receipt", paused):
        try:
            recovery.capture(*args)
        except FileExistsError:
            return
        raise AssertionError("duplicate destination was published")


def run(folder):
    pins = read_journal(EVIDENCE / "fork-pins.json")
    heads = {d["sha256"]: d for d in read_journal(EVIDENCE / "fork-controls.json")["decisions"].values()}
    journal = read_journal(EVIDENCE / "authority-journal.json")
    books = EVIDENCE / "statements"
    ctx = get_context("spawn")
    trials = []
    with TemporaryDirectory() as tmp:
        root = Path(tmp)
        registry = root / "registry.sqlite"
        publish(registry, pins["inventory"], heads, journal, checkpoint_sha256(journal))
        request = recovery.acknowledge(folder, books, registry)
        for i in range(3):
            target = root / str(i) / "point.zip"
            target.parent.mkdir()
            args = (folder, books, registry, target)
            dead = ctx.Process(target=publish_and_stop, args=((*args, request),))
            dead.start()
            dead.join(60)
            if dead.is_alive():
                dead.kill()
                dead.join()
                raise AssertionError("publisher did not reach final link")
            assert dead.exitcode == -signal.SIGKILL
            retained = recovery.recover_receipt(target, request)
            other_target = target.with_name("other.zip")
            other = target.with_name(stage_prefix(other_target) + "1" * 32)
            other.mkdir()
            (other / ".capture-target").write_bytes(os.fsencode(other_target.name))
            sentinel = other / "keep"
            sentinel.write_text("other destination")
            link = target.with_name(stage_prefix(target) + "0" * 32)
            link.symlink_to(other, target_is_directory=True)
            ready, release = ctx.Event(), ctx.Event()
            live = ctx.Process(target=live_publisher, args=(args, ready, release))
            live.start()
            try:
                assert ready.wait(45), "second publisher did not enter its stage"
                start = monotonic_ns()
                result = recovery.clean_stages(target)
                elapsed = (monotonic_ns() - start) / 1e6
                assert result == dict(retired=1, active=1, unrecognized=1)
            finally:
                release.set()
                live.join(60)
                if live.is_alive():
                    live.kill()
                    live.join()
            assert live.exitcode == 0
            repeat = recovery.clean_stages(target)
            assert repeat == dict(retired=0, active=0, unrecognized=1)
            assert link.is_symlink() and sentinel.read_text() == "other destination"
            assert retained == recovery.recover_receipt(target, request)
            replay = recovery.replay(target, retained, pins["combined"], "2026-01-01T00:09:00Z")
            balances = replay["selected"]["deposits_minor_by_currency"]
            assert balances == {"EUR": 3724902, "USD": 3360135}
            trials.append(dict(scan=result, repeat=repeat, scan_ms=round(elapsed, 3),
                               archive_sha256=retained["archive"], archive_bytes=target.stat().st_size,
                               files_verified=len(request["files"]), balances_minor=balances))
    return dict(inventory=pins["inventory"], trials=trials)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    print(json.dumps(run(parser.parse_args().folder), indent=2))
