"""Paired synthetic staging drill on a cooperative local POSIX filesystem."""
import argparse
from importlib.util import module_from_spec, spec_from_file_location
import json
from multiprocessing import get_context
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic_ns
from unittest.mock import patch

from recon import capture_staging


def implementation(baseline):
    if baseline is None:
        return capture_staging
    spec = spec_from_file_location("baseline_staging", baseline)
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def gated_clean(baseline, target, paused, release):
    api = implementation(baseline)
    remove = api.shutil.rmtree

    def pause(path, *args, **kwargs):
        if not paused.is_set():
            # Simulate interruption after some payload has been removed.
            next(target.parent.glob(api.stage_prefix(target) + "*/batch/partial")).unlink()
            paused.set()
            if not release.wait(25):
                raise TimeoutError("deletion gate expired")
        return remove(path, *args, **kwargs)

    with patch.object(api.shutil, "rmtree", pause):
        counts = api.clean_stages(target)
        assert counts["retired"] == 1


def publish(baseline, target, ready, done, timings):
    api = implementation(baseline)
    ready.set()
    start = monotonic_ns()
    with api.capture_stage(target) as stage:
        payload = stage / "archive"
        payload.write_bytes(b"staged synthetic archive")
        os.link(payload, target)
    timings.put(round((monotonic_ns() - start) / 1e6, 3))
    done.set()


def trial(baseline=None, kill=False):
    ctx = get_context("spawn")
    with TemporaryDirectory() as folder:
        target = Path(folder) / "close.zip"
        other = target.with_name("next.zip")
        stage = target.with_name(capture_staging.stage_prefix(target) + "a" * 32)
        (stage / "batch").mkdir(parents=True)
        (stage / ".capture-target").write_bytes(os.fsencode(target.name))
        for name in ("partial", "remaining"):
            (stage / "batch" / name).write_bytes(b"synthetic row")
        paused, release, ready, done = [ctx.Event() for _ in range(4)]
        timings = ctx.Queue()
        cleaner = ctx.Process(target=gated_clean, args=(baseline, target, paused, release))
        writer = ctx.Process(target=publish, args=(baseline, other, ready, done, timings))
        cleaner.start()
        try:
            assert paused.wait(10), "cleaner did not reach deletion"
            writer.start()
            assert ready.wait(10), "writer did not enter trial"
            during_pause = done.wait(1)
            if baseline is None:
                assert capture_staging.clean_stages(target)["active"] == 1
            if kill:
                cleaner.kill()
        finally:
            # A process killed inside Event.wait cannot acknowledge notification.
            if not kill:
                release.set()
            for process in (cleaner, writer):
                if process.pid is not None:
                    process.join(10)
                    if process.is_alive():
                        process.kill()
                        process.join()
        assert writer.exitcode == 0
        assert cleaner.exitcode == (-9 if kill else 0)
        assert during_pause == (baseline is None)
        assert other.read_bytes() == b"staged synthetic archive"
        retry = capture_staging.clean_stages(target)
        assert retry["retired"] == int(kill) and not stage.exists()
        return dict(published_while_paused=during_pause,
                    publisher_ms=timings.get(timeout=2), retry_retired=retry["retired"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", type=Path, required=True,
                        help="capture_staging.py extracted from commit a5bfe57")
    args = parser.parse_args()
    rows = []
    for i in range(3):
        pair = {}
        for arm in (("old", "new") if i % 2 == 0 else ("new", "old")):
            pair[arm] = trial(args.baseline if arm == "old" else None)
        rows.append(pair)
    print(json.dumps(dict(pairs=rows, cleaner_death=trial(kill=True)), indent=2))
