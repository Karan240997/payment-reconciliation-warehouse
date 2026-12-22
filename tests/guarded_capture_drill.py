"""Exercise the two lock orderings using separate processes and synthetic data."""
from argparse import ArgumentParser
from concurrent.futures import ProcessPoolExecutor
import json
from multiprocessing import get_context
from multiprocessing.managers import SyncManager
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter
from unittest.mock import patch

from recon import recovery_point
from recon.authority import read_journal
from recon.authority_store import publish
from recon.distinct_close_drill import EVIDENCE
from recon.issuer_policy import checkpoint_sha256
from recon.store import writer_lock


def capture_worker(args, started, reserved, resume):
    capture = recovery_point.capture

    def paused(*values):
        reserved.set()
        if not resume.wait(15):
            raise TimeoutError("capture gate")
        return capture(*values)

    started.set()
    with patch.object(recovery_point, "capture", paused):
        return recovery_point.capture_requested(*args)


def advance(args, started):
    registry, inventory, heads, document, old = args
    started.set()
    return publish(registry, inventory, heads, document, checkpoint_sha256(document), expected=old)


def run(folder):
    pins = read_journal(EVIDENCE / "fork-pins.json")
    original, extension = [read_journal(EVIDENCE / n) for n in ("authority-journal.json", "authority-extension.json")]
    heads = {x["sha256"]: x for x in read_journal(EVIDENCE / "fork-controls.json")["decisions"].values()}
    books = EVIDENCE / "statements"
    with TemporaryDirectory() as tmp, SyncManager(address=("127.0.0.1", 0)) as manager, ProcessPoolExecutor(
            max_workers=2, mp_context=get_context("spawn")) as pool:
        root = Path(tmp)
        registry = root / "registry.db"
        old = checkpoint_sha256(original)
        publish(registry, pins["inventory"], heads, original, old)
        request = recovery_point.acknowledge(folder, books, registry)
        args = (folder, books, registry, root / "guarded.zip", request)
        started, reserved, resume, publishing = [manager.Event() for _ in range(4)]
        start = perf_counter()
        with writer_lock(folder / "ledger.duckdb"):
            future = pool.submit(capture_worker, args, started, reserved, resume)
            assert started.wait(15)
            assert not reserved.wait(.1), "capture passed a live ledger writer"
        assert reserved.wait(15)
        try:
            update = pool.submit(advance, (registry, pins["inventory"], heads, extension, old), publishing)
            assert publishing.wait(15)
            assert not update.done()
            try:
                update.result(timeout=.1)
            except TimeoutError:
                pass
            else:
                raise AssertionError("publisher committed while capture held the reservation")
        finally:
            resume.set()
        point = future.result(timeout=30)
        elapsed = round(1000 * (perf_counter() - start), 3)
        assert update.result(timeout=15) == "published"
        assert point["registry"] == request["registry"]
        after = recovery_point.acknowledge(folder, books, registry)
        assert after["registry"] != request["registry"]
        rejected = root / "stale.zip"
        try:
            recovery_point.capture_requested(folder, books, registry, rejected, request)
        except ValueError as error:
            assert str(error) == "requested_boundary_changed"
        else:
            raise AssertionError("stale request accepted")
        assert not rejected.exists()
        # At this historical cutoff the prior journal still had the combined head.
        report = recovery_point.replay(args[3], point, pins["combined"], "2026-01-01T00:09:00Z")
        amounts = report["selected"]["deposits_minor_by_currency"]
        assert amounts == {"EUR": 3724902, "USD": 3360135}
        return dict(requested_registry=request["registry"], later_registry=after["registry"],
                    files_checked=len(request["files"]), captured_bytes=args[3].stat().st_size,
                    writer_wait_probe_ms=100, registry_wait_probe_ms=100, capture_wall_ms=elapsed,
                    stale_archive_visible=rejected.exists(), restored_deposits_minor=amounts)


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    print(json.dumps(run(parser.parse_args().folder), indent=2))
