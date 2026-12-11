"""Export a deterministic, verified ZIP from a checkpointed historical decision and its source files."""
import argparse
import json
from pathlib import Path
from shutil import copyfileobj
from tempfile import NamedTemporaryFile
from zipfile import ZIP_STORED, ZipFile, ZipInfo

from .issuer_policy import ARCHIVED_DECISIONS, checkpoint_sha256
from .processor_statement import unique_fields
from .verify_bundle import BOOK, FORMAT, RECORD, SIGNATURE, delivery_name, verify_bundle


def export_bundle(output, decision, book, signature, manifests):
    decision_bytes = decision.read_bytes()
    record = json.loads(decision_bytes.decode("utf-8"), object_pairs_hook=unique_fields)
    digest = checkpoint_sha256(record)
    if digest not in ARCHIVED_DECISIONS:
        raise ValueError("unrecorded_checkpoint")
    run_ids = [receipt["run"] for receipt in record["verified_runs"]]
    if set(manifests) != set(run_ids):
        raise ValueError("expected_exact_manifest_set")
    sources = [(BOOK, book), (SIGNATURE, signature)]
    sources.extend((delivery_name(index), manifests[run]) for index, run in enumerate(run_ids))
    if output.resolve() in {Path(path).resolve() for path in [decision, book, signature, *manifests.values()]}:
        raise ValueError("output_conflicts_with_input")
    with NamedTemporaryFile(dir=output.parent, delete=False) as temp:
        staged = Path(temp.name)
    try:
        with ZipFile(staged, "w", compression=ZIP_STORED) as archive:
            archive.comment = FORMAT
            archive.writestr(ZipInfo(RECORD), decision_bytes)
            for name, path in sources:
                with Path(path).open("rb") as source, archive.open(ZipInfo(name), "w") as member:
                    copyfileobj(source, member, 1024 * 1024)
        verify_bundle(staged, digest)
        staged.replace(output)
    finally:
        staged.unlink(missing_ok=True)
    return {"status": "exported", "bytes": output.stat().st_size, "members": len(sources) + 1}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--decision", required=True, type=Path)
    parser.add_argument("--statement", required=True, nargs=2, type=Path, metavar=("BOOK", "SIGNATURE"))
    parser.add_argument("--manifest", required=True, action="append", nargs=2, metavar=("RUN", "PARQUET"))
    args = parser.parse_args()
    manifests = dict(args.manifest)
    if len(manifests) != len(args.manifest):
        parser.error("each manifest run ID must be unique")
    try:
        result = export_bundle(args.output, args.decision, *args.statement, manifests)
    except (ValueError, OSError) as error:
        print(json.dumps({"status": "rejected", "reason": str(error)}))
        return 1
    print(json.dumps(result))


if __name__ == "__main__":
    raise SystemExit(main())
