"""Replay the synthetic financial cutoff from only a recovery archive and retained receipt."""
import argparse
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter
from zipfile import ZipFile, ZIP_DEFLATED

from recon.authority import read_journal
from recon.authority_store import publish
from recon.issuer_policy import checkpoint_sha256
from recon.recovery_point import capture, replay
from recon.distinct_close_drill import EVIDENCE


def run(source):
    pins = read_journal(EVIDENCE / "fork-pins.json")
    heads = {v["sha256"]: v for v in read_journal(EVIDENCE / "fork-controls.json")["decisions"].values()}
    with TemporaryDirectory() as tmp:
        root = Path(tmp)
        registry = root / "authority.sqlite"
        prior = None
        for name in ("authority-journal.json", "authority-extension.json"):
            doc = read_journal(EVIDENCE / name)
            pin = checkpoint_sha256(doc)
            publish(registry, pins["inventory"], heads, doc, pin, expected=prior)
            prior = pin
        bundle = root / "bundle.zip"
        point = capture(source, EVIDENCE / "statements", registry, bundle)
        registry.unlink()
        rows = []
        for at in ("2026-01-01T00:10:59.999999Z", "2026-01-01T00:11:00Z"):
            start = perf_counter()
            try:
                report = replay(bundle, point, pins["combined"], at)
                result = report["selected"]["deposits_minor_by_currency"]
            except ValueError as error:
                result = str(error)
            rows.append(dict(at=at, result=result, replay_ms=round((perf_counter()-start)*1000, 3)))
        assert [r["result"] for r in rows] == [{"EUR": 3724902, "USD": 3360135}, "head_ineligible_at_cutoff"]
        changed = root / "other.zip"
        with ZipFile(bundle) as src, ZipFile(changed, "w", compression=ZIP_DEFLATED) as out:
            for name in src.namelist():
                out.writestr(name, src.read("late.parquet" if name == "base.parquet" else name))
        try:
            replay(changed, point, pins["combined"], rows[0]["at"])
        except ValueError as error:
            assert str(error) == "recovery_archive_mismatch"
        else:
            raise AssertionError("substituted financial input accepted")
        return dict(point=point, archive_bytes=bundle.stat().st_size, replays=rows,
                    substituted_manifest="recovery_archive_mismatch")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    print(json.dumps(run(parser.parse_args().folder), indent=2))
