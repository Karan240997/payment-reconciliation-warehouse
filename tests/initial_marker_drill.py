"""Interrupt capture on both sides of the initial directory ownership stamp."""
import argparse
import json
from multiprocessing import get_context
import os
from pathlib import Path
import signal
from time import monotonic_ns
from unittest.mock import patch

from recon import recovery_point as recovery
from recon.distinct_close_drill import EVIDENCE
from marker_unlink_drill import run
from shared_parent_drill import implementation


def interrupt_capture(args, baseline, boundary):
    api = implementation(baseline)
    target = args[-1]
    mkdir, write = Path.mkdir, Path.write_bytes

    def after_mkdir(path, *params, **kwargs):
        result = mkdir(path, *params, **kwargs)
        if path.parent == target.parent and path.name.startswith(api.stage_prefix(target)):
            os.kill(os.getpid(), signal.SIGKILL)
        return result

    def before_marker(path, data):
        if path.name == ".capture-target" and path.parent.parent == target.parent:
            os.kill(os.getpid(), signal.SIGKILL)
        return write(path, data)

    hook = patch.object(Path, "mkdir", after_mkdir) if boundary == "after_mkdir" else patch.object(
        Path, "write_bytes", before_marker)
    with patch.object(recovery, "capture_stage", api.capture_stage), hook:
        recovery.capture(*args)


def trial(folder, registry, request, pins, target, baseline):
    api = implementation(baseline)
    target.parent.mkdir()
    results = {}
    for boundary in ("after_mkdir", "before_marker"):
        directory = target.parent / boundary
        directory.mkdir()
        archive = directory / target.name
        args = (folder, EVIDENCE / "statements", registry, archive)
        child = get_context("spawn").Process(target=interrupt_capture, args=(args, baseline, boundary))
        child.start()
        child.join(60)
        if child.is_alive():
            child.kill()
            child.join()
            raise TimeoutError(boundary)
        assert child.exitcode == -signal.SIGKILL and not archive.exists()
        stage, = directory.glob(api.stage_prefix(archive) + "*")
        assert not list(stage.iterdir())
        lookalike = directory / (api.stage_prefix(archive) + "0" * 32)
        lookalike.mkdir()
        start = monotonic_ns()
        scan = api.clean_stages(archive)
        scan_ms = (monotonic_ns() - start) / 1e6
        repeat = api.clean_stages(archive)
        proven = baseline is None and boundary == "before_marker"
        assert scan == dict(retired=int(proven), active=0, unrecognized=2 - int(proven))
        assert repeat == dict(retired=0, active=0, unrecognized=scan["unrecognized"])
        assert stage.exists() != proven and lookalike.is_dir()
        with patch.object(recovery, "capture_stage", api.capture_stage):
            receipt = recovery.capture(*args)
        assert receipt == recovery.recover_receipt(archive, request)
        replay = recovery.replay(archive, receipt, pins["combined"], "2026-01-01T00:09:00Z")
        balances = replay["selected"]["deposits_minor_by_currency"]
        assert balances == {"EUR": 3724902, "USD": 3360135}
        results[boundary] = dict(scan=scan, repeat=repeat, scan_ms=round(scan_ms, 3),
                                 retry_archive_sha256=receipt["archive"],
                                 files_verified=len(request["files"]), balances_minor=balances)
    return results


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    parser.add_argument("--baseline", type=Path, help="staging implementation from ea494732")
    args = parser.parse_args()
    print(json.dumps(run(args.folder, args.baseline, trial), indent=2))
