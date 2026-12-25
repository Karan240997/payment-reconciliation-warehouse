"""Recover a receipt after the publisher dies immediately after installing the final link."""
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
from recon.distinct_close_drill import EVIDENCE
from recon.issuer_policy import checkpoint_sha256


def publish_and_stop(args):
    target = args[3]
    install = os.link

    def installed(source, destination, *rest, **kwargs):
        install(source, destination, *rest, **kwargs)
        if destination == target:
            os.kill(os.getpid(), signal.SIGKILL)

    with patch.object(os, "link", installed):
        recovery.capture_requested(*args)


def run(folder):
    pins = read_journal(EVIDENCE / "fork-pins.json")
    heads = {d["sha256"]: d for d in read_journal(EVIDENCE / "fork-controls.json")["decisions"].values()}
    journal = read_journal(EVIDENCE / "authority-journal.json")
    books = EVIDENCE / "statements"
    samples = []
    with TemporaryDirectory() as tmp:
        root = Path(tmp)
        registry = root / "registry.sqlite"
        publish(registry, pins["inventory"], heads, journal, checkpoint_sha256(journal))
        request = recovery.acknowledge(folder, books, registry)
        for index in range(3):
            target = root / str(index) / "point.zip"
            target.parent.mkdir()
            proc = get_context("spawn").Process(target=publish_and_stop,
                args=((folder, books, registry, target, request),))
            proc.start()
            proc.join(60)
            if proc.is_alive():
                proc.kill()
                proc.join()
                raise AssertionError("publisher did not reach final publication")
            assert proc.exitcode == -signal.SIGKILL
            identity = target.stat()
            with target.open("rb") as source:
                expected = recovery.digest(source)
            receipts, timings = [], []
            for _ in range(2):
                start = monotonic_ns()
                receipts.append(recovery.recover_receipt(target, request))
                timings.append(round((monotonic_ns() - start) / 1e6, 3))
            assert receipts[0] == receipts[1]
            assert receipts[0]["archive"] == expected and os.path.samestat(identity, target.stat())
            report = recovery.replay(target, receipts[0], pins["combined"], "2026-01-01T00:09:00Z")
            balances = report["selected"]["deposits_minor_by_currency"]
            assert balances == {"EUR": 3724902, "USD": 3360135}
            samples.append(dict(holder_exitcode=proc.exitcode, verified_files=len(request["files"]),
                                archive_sha256=expected, archive_bytes=identity.st_size,
                                readback_ms=timings, balances_minor=balances,
                                abandoned_staging_dirs=sum(p.is_dir() for p in target.parent.iterdir())))
    return dict(inventory=pins["inventory"], trials=samples)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    print(json.dumps(run(parser.parse_args().folder), indent=2))
