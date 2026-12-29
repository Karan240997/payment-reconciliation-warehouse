"""Recover a real synthetic archive after the publisher dies at final marker unlink."""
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
from shared_parent_drill import implementation


def interrupt_capture(args, baseline):
    api = implementation(baseline)
    unlink = Path.unlink

    def interrupt(path, *params, **kwargs):
        result = unlink(path, *params, **kwargs)
        if path.name == ".capture-target":
            os.kill(os.getpid(), signal.SIGKILL)
        return result

    with patch.object(recovery, "capture_stage", api.capture_stage), patch.object(Path, "unlink", interrupt):
        recovery.capture(*args)


def trial(folder, registry, request, pins, target, baseline):
    api = implementation(baseline)
    target.parent.mkdir()
    args = (folder, EVIDENCE / "statements", registry, target)
    child = get_context("spawn").Process(target=interrupt_capture, args=(args, baseline))
    child.start()
    child.join(60)
    if child.is_alive():
        child.kill()
        child.join()
        raise TimeoutError("publisher missed the marker boundary")
    assert child.exitcode == -signal.SIGKILL
    stage, = target.parent.glob(api.stage_prefix(target) + "*")
    assert list(stage.iterdir()) == []
    before = recovery.recover_receipt(target, request)
    # An empty, independently created lookalike shares the complete name pattern.
    lookalike = target.with_name(api.stage_prefix(target) + "0" * 32)
    lookalike.mkdir()
    start = monotonic_ns()
    scan = api.clean_stages(target)
    elapsed = (monotonic_ns() - start) / 1e6
    repeat = api.clean_stages(target)
    recovered = baseline is None
    unrecognized = 1 if recovered else 2
    assert scan == dict(retired=int(recovered), active=0, unrecognized=unrecognized)
    assert repeat == dict(retired=0, active=0, unrecognized=unrecognized)
    assert stage.exists() != recovered and lookalike.is_dir()
    after = recovery.recover_receipt(target, request)
    assert before == after
    replay = recovery.replay(target, after, pins["combined"], "2026-01-01T00:09:00Z")
    balances = replay["selected"]["deposits_minor_by_currency"]
    assert balances == {"EUR": 3724902, "USD": 3360135}
    return dict(retired=scan["retired"], repeat_retired=repeat["retired"],
                scan_ms=round(elapsed, 3), archive_sha256=after["archive"],
                files_verified=len(request["files"]), balances_minor=balances)


def run(folder, baseline, trial_fn=trial):
    pins = read_journal(EVIDENCE / "fork-pins.json")
    heads = {d["sha256"]: d for d in read_journal(EVIDENCE / "fork-controls.json")["decisions"].values()}
    journal = read_journal(EVIDENCE / "authority-journal.json")
    results = []
    with TemporaryDirectory() as tmp:
        root = Path(tmp)
        registry = root / "registry.sqlite"
        publish(registry, pins["inventory"], heads, journal, checkpoint_sha256(journal))
        request = recovery.acknowledge(folder, EVIDENCE / "statements", registry)
        orders = [("new",)] if baseline is None else [("old", "new"), ("new", "old"), ("old", "new")]
        for i, arms in enumerate(orders):
            pair = {}
            for arm in arms:
                target = root / f"{i}-{arm}" / "point.zip"
                pair[arm] = trial_fn(folder, registry, request, pins, target,
                                     baseline if arm == "old" else None)
            results.append(pair)
    return dict(inventory=pins["inventory"], pairs=results)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    parser.add_argument("--baseline", type=Path, help="prior staging implementation for paired comparison")
    args = parser.parse_args()
    print(json.dumps(run(args.folder, args.baseline), indent=2))
