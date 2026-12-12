"""Check incorrect currency claims against a complete, otherwise genuine synthetic batch."""
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from zipfile import ZipFile, ZipInfo

from recon.batch_bundle import INDEX, verify_batch
from recon.issuer_policy import checkpoint_sha256
from recon.mixed_currency_drill import INDEX_PIN


def drill(path):
    outcomes = {}
    with ZipFile(path) as original, TemporaryDirectory() as scratch:
        index = json.loads(original.read(INDEX))
        eur = index["deposits_minor_by_currency"]["EUR"]
        usd = index["deposits_minor_by_currency"]["USD"]
        controls = [
            ("scalar_sum", eur + usd, "invalid_currency_totals"),
            ("combined_as_eur", {"EUR": eur + usd}, "currency_totals_mismatch"),
            ("swapped_currency_labels", {"EUR": usd, "USD": eur}, "currency_totals_mismatch"),
            ("duplicate_attestation_overcount", {"EUR": eur + 3352171, "USD": usd}, "currency_totals_mismatch"),
        ]
        for name, claim, expected in controls:
            candidate = index | {"deposits_minor_by_currency": claim}
            output = Path(scratch) / "wrong.zip"
            with ZipFile(output, "w") as changed:
                changed.comment = original.comment
                for member in original.infolist():
                    data = json.dumps(candidate).encode() if member.filename == INDEX else original.read(member)
                    changed.writestr(ZipInfo(member.filename), data)
            for pin, status in [(INDEX_PIN, "batch_checkpoint_mismatch"), (checkpoint_sha256(candidate), expected)]:
                try:
                    verify_batch(output, pin)
                except ValueError as error:
                    if str(error) != status:
                        raise
                else:
                    raise ValueError("wrong_currency_claim_accepted")
            outcomes[name] = {"original_pin": "batch_checkpoint_mismatch", "own_pin": expected}
    return outcomes


if __name__ == "__main__":
    print(json.dumps(drill(Path(sys.argv[1])), indent=2))
