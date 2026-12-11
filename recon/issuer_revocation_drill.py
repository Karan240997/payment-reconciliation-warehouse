"""Exercise current and historical decisions using a prepared, signed synthetic warehouse."""
import argparse
import hashlib
import json
from pathlib import Path
from shutil import copyfile
from subprocess import run
import sys
from tempfile import TemporaryDirectory
from time import perf_counter

EVIDENCE = Path(__file__).resolve().parents[1] / "evidence"


def file_digest(path):
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def check_close(database, inputs, *, version=1, historical=False, batch="mesa-EUR-01",
                signature=None, manifests=True, expected):
    name = "mesa-book" if version == 1 else "mesa-book-v2"
    book = EVIDENCE / "statements" / name
    command = [sys.executable, "-m", "recon.approval_replay", str(database), batch, "mesa", "EUR", "2",
               "--signed-statement", str(book.with_suffix(".json")), str(signature or book.with_suffix(".sig")),
               "--expected-statement-version", str(version)]
    if manifests:
        for source in ("base", "late"):
            command.extend(["--manifest", source, str(inputs / f"{source}.parquet")])
    if historical:
        command.append("--historical-decision")
    started = perf_counter()
    result = run(command, capture_output=True, text=True)
    elapsed = perf_counter() - started
    report = json.loads(result.stdout)
    wanted_exit = 0 if expected in {"verified", "verified_historical"} else 1
    if (result.returncode, report["status"]) != (wanted_exit, expected):
        raise ValueError(f"{expected}: exit {result.returncode}, report {report}, stderr {result.stderr}")
    return report, elapsed


def drill(inputs, rounds):
    database = inputs / "signed.duckdb"
    before = file_digest(database)
    lanes = {
        "original_current": dict(expected="statement_key_revoked"),
        "original_historical": dict(expected="verified_historical", historical=True),
        "rotated_current": dict(expected="verified", version=2),
    }
    times = {name: [] for name in lanes}
    reports = {}
    for iteration in range(rounds):
        names = list(lanes)
        for name in names[iteration % len(names):] + names[:iteration % len(names)]:
            result, seconds = check_close(database, inputs, **lanes[name])
            if name in reports and result != reports[name]:
                raise ValueError(f"Non-reproducible replay in {name}")
            times[name].append(round(seconds, 6))
            reports[name] = result
    if reports["original_current"]["verified_runs"]:
        raise ValueError("Revoked-key replay consumed a manifest")
    rotated_history, _ = check_close(database, inputs, version=2, historical=True, expected="verified_historical")
    for name, historical in [("signed", reports["original_historical"]), ("rotated", rotated_history)]:
        # Verify all fields in the original source record, including ordered manifest identities.
        original = json.loads((EVIDENCE / f"{name}-book-replay.json").read_text())
        historical_record = {key: historical[key] for key in original}
        historical_record["status"] = "verified"
        if historical_record != original:
            raise ValueError(f"{name} financial replay diverged from the pre-incident record")
    controls = {"rotated_historical": rotated_history["status"]}
    with TemporaryDirectory() as temp:
        folder = Path(temp)
        sibling = folder / "sibling.duckdb"
        copyfile(database, sibling)
        run([sys.executable, "-m", "recon", "sign-off", str(sibling), "mesa-EUR-02", "mesa", "EUR", "2",
             "demo", "Journal matched"], check=True, capture_output=True)
        controls["unrecorded_sibling"] = check_close(
            sibling, inputs, batch="mesa-EUR-02", historical=True, expected="historical_decision_unrecorded")[0]["status"]
        missing = folder / "missing.sig"
        bad = folder / "tampered.sig"
        bad.write_text("00" * 64)
        for name, options in [
            ("missing_signature", dict(signature=missing, expected="statement_unreadable")),
            ("altered_signature", dict(signature=bad, expected="statement_signature_invalid")),
            ("missing_manifest", dict(manifests=False, expected="source_not_supplied")),
        ]:
            controls[name] = check_close(database, inputs, historical=True, **options)[0]["status"]
    if file_digest(database) != before:
        raise ValueError("Replay changed the original signed database")
    return {"lanes": reports, "controls": controls, "original_database_unchanged": True}, times


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("inputs", type=Path, help="directory with signed.duckdb and both delivery manifests")
    parser.add_argument("--rounds", type=int, default=1)
    args = parser.parse_args()
    if args.rounds < 1:
        parser.error("--rounds must be positive")
    report, times = drill(args.inputs, args.rounds)
    for name, data in [("issuer-revocation", report), ("issuer-revocation-seconds", times)]:
        (args.inputs / f"{name}.json").write_text(json.dumps(data, indent=2) + "\n")


if __name__ == "__main__":
    main()
