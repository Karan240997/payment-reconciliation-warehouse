"""Post-approval correction drill with an independent, three-delivery journal."""
from dataclasses import replace
from hashlib import sha256
from html import escape

from .fixture import Event, payload
from .store import apply, init, sign_off, snapshot, timeline


def run_history_drill(output, write_parquet, start_worker):
    folder = output / "approval-drill"
    folder.mkdir()
    database = folder / "close.duckdb"
    original = folder / "original.parquet"
    correction = folder / "corrected-fee.parquet"

    key = ("orbit-USD-signoff", "orbit", "USD")
    capture = Event("demo-capture", 1, key[1], key[2], key[0],
                    "2025-01-01", "2025-01-01", "capture", 12_500)
    fee = replace(capture, event_id="demo-fee", kind="fee", cents=500)
    adjusted_fee = replace(fee, version=2, ingested_day="2025-01-03", cents=775)
    write_parquet(original, [capture, fee])
    write_parquet(correction, [adjusted_fee])

    init(database, [(*key, 12_000)])
    apply(database, original, "january-close")
    reviewer = "Demo finance reviewer"
    reason = "Journal and processor statement match at 12,000 USD minor units."
    if not sign_off(database, *key, 1, reviewer, reason):
        raise RuntimeError("Initial approval must be recorded")
    signed = timeline(database, *key)
    if [(r["action"], r["revision"]) for r in signed] != [("close", 1), ("sign_off", 1)]:
        raise RuntimeError("Initial close and approval must reference revision 1")
    signed_revision = signed[1]
    if (signed_revision["reviewer"], signed_revision["reason"], signed_revision["sources"]) != (
            reviewer, reason, [[capture.event_id, 1], [fee.event_id, 1]]):
        raise RuntimeError("The initial approval evidence does not match the signed journal")
    if signed[0]["variance"] != 0 or signed[0]["status"] != "balanced":
        raise RuntimeError("Approval fixture must initially balance")
    if sign_off(database, *key, 1, reviewer, reason) or timeline(database, *key) != signed:
        raise RuntimeError("Identical approval retry duplicated or changed the approval")

    before = snapshot(database)
    run_id = "late-fee"
    if start_worker(database, correction, run_id, "after-history").wait() != 74:
        raise RuntimeError("Expected a process interruption after recording the correction history")
    if snapshot(database) != before or timeline(database, *key) != signed:
        raise RuntimeError("An interrupted correction changed the visible close or its history")

    workers = [start_worker(database, correction, run_id) for _ in range(2)]
    codes = [worker.wait() for worker in workers]
    if any(codes):
        raise RuntimeError(f"Overlapping correction retries failed: {codes}")
    observed = timeline(database, *key)
    if observed[:-1] != signed:
        raise RuntimeError("Replays changed the prior approval or created duplicate reopen events")
    reopened = observed[-1]
    expected_sha = sha256(correction.read_bytes()).hexdigest()
    expected = {"action": "reopen", "revision": 2, "prior_revision": 1, "status": "variance",
                "variance": -275, "run_id": run_id, "manifest_sha": expected_sha,
                "sources": [[adjusted_fee.event_id, adjusted_fee.version]]}
    if any(reopened[k] != v for k, v in expected.items()):
        raise RuntimeError("Correction lineage or signed financial variance differs from the journal")
    try:
        sign_off(database, *key, 1, reviewer, reason)
    except ValueError as error:
        if "stale" not in str(error):
            raise RuntimeError("Unexpected reason for refusing the earlier revision") from error
    else:
        raise RuntimeError("Stale approval of revision 1 was accepted")

    after = snapshot(database)
    if after[0] != [payload(capture), payload(adjusted_fee)]:
        raise RuntimeError("Recovered financial rows differ from the independent fixture")
    if apply(database, correction, run_id) or snapshot(database) != after:
        raise RuntimeError("A later retry altered the financial state or manifest receipt")
    if after[3] != 2 or timeline(database, *key) != observed:
        raise RuntimeError("Expected two distinct receipts and an unchanged three-action timeline")
    return {"batch": key[0], "processor": key[1], "currency": key[2], "statement_minor": 12_000,
            "corrected_fee": {"event_id": fee.event_id, "before": fee.cents, "after": adjusted_fee.cents},
            "completed_manifests": after[3], "overlapping_retries": len(workers),
            "reopens": sum(r["action"] == "reopen" for r in observed), "timeline": observed}


def history_html(drill):
    actions = {"close": "Close recorded", "sign_off": "Finance sign-off", "reopen": "Close reopened"}
    entries = []
    for row in drill["timeline"]:
        reviewer = escape(row["reviewer"] or "")
        reason = escape(row["reason"] or "")
        run_id = escape(row["run_id"] or "")
        digest = escape(row["manifest_sha"] or "")
        provenance = f'<p>Manifest <code>{run_id}</code> · SHA-256 <code>{digest}</code></p>' if digest else ""
        sources = ", ".join(f"{escape(event)} v{version}" for event, version in row["sources"])
        actor = f'<p>{reviewer} · {reason}</p>' if reviewer else ""
        entries.append(f'<li><strong>{actions[row["action"]]}</strong> · revision {row["revision"]}'
                       f' · {escape(row["status"])} · signed variance {row["variance"]:+,}'
                       f' USD minor units{actor}<p>Source records: {sources}</p>{provenance}</li>')
    fee = drill["corrected_fee"]
    return (f'<section aria-labelledby="approval-heading"><h2 id="approval-heading">After Finance signs off</h2>'
            f'<p>In batch <code>{escape(drill["batch"])}</code>, the processor statement stayed at '
            f'{drill["statement_minor"]:,} USD minor units. Two days after close, the journal fee changed from '
            f'{fee["before"]:,} to {fee["after"]:,}. The original approval still belongs to revision 1.</p>'
            f'<ol>{"".join(entries)}</ol><p>Two concurrent retries produced {drill["reopens"]} reopen. '
            'The stale approval was rejected.</p></section>')
