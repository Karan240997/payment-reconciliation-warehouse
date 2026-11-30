"""A replay lab for settlement close. All processor data is invented."""
import argparse

from html import escape
import json
import platform
from pathlib import Path
import subprocess
import sys
import tempfile
import time

import duckdb
from .fixture import fixture, payload
from .history_drill import history_html, run_history_drill
from .store import FIELDS, apply, init, sign_off, snapshot, timeline


def parquet(path, rows):
    con = duckdb.connect()
    try:
        con.execute("""CREATE TEMP TABLE raw(
          event_id VARCHAR, version INTEGER, processor VARCHAR, currency VARCHAR,
          batch VARCHAR,effective_day DATE, ingested_day DATE,kind VARCHAR,cents BIGINT)""")
        # CSV is a transient bulk-loader only; preserve the explicit types used by the stage.
        import csv
        with tempfile.NamedTemporaryFile(mode="w", newline="", encoding="utf-8", suffix=".csv") as f:
            csv.writer(f).writerows(map(payload, rows))
            f.flush()
            con.execute(f"COPY raw ({FIELDS}) FROM (?) (HEADER FALSE, FORMAT CSV)", [f.name])
        con.execute("COPY raw TO (?) (FORMAT PARQUET)", [str(path)])
    finally:
        con.close()


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def report_html(report):
    rows = []
    previous_by_key = {tuple(row[:3]): row[6] for row in report.get("initial_close_rows", [])}

    def amount(value, signed=False):
        if value is None:
            return "unavailable"
        return format(value, "+," if signed else ",")

    explanations = {
        "quarantine": "Conflicting source version; fix the source before close.",
        "missing_statement": "Processor statement required before settlement can be verified.",
        "variance": "Compare processor statement with the corrected journal.",
        "balanced": "Statement and latest valid journal agree.",
    }
    for current in report["close_rows"]:
        batch, processor, currency, events, net, deposit, variance, late, status = current
        previous = (previous_by_key.get((batch, processor, currency)) if "initial_close_rows" in report
                    else report["initial_closes"].get(batch))
        difference = "Signed variance unavailable" if variance is None else f"{amount(variance, True)} {escape(currency)} minor units"
        rows.append(f'<details data-status="{escape(status)}"><summary><strong>{escape(batch)}</strong> '
                    f'<span>{escape(status)}</span> <b>{difference}</b></summary>'
                    f'<p>{escape(explanations[status])}</p><p>Processor {escape(processor)} · currency {escape(currency)}'
                    f' · latest {events:,} events · journal {net:,} · statement {amount(deposit)}'
                    f' · maximum arrival lag {late} days · initial signed variance {amount(previous, True)}.</p></details>')
    example = report["late_reconciliation_example"]
    batch = escape(example["batch"])
    prior = report["initial_closes"][example["batch"]]
    rows_html = "".join(
        '<tr><td><code>' + escape(item["event"]) + '</code></td>'
        '<td>' + escape(item["kind"]) + '</td>'
        f'<td>{item["first"]:,} → {item["latest"]:,}</td>'
        '<td>' + escape(item["arrival"]) + '</td></tr>'
        for item in report["late_source_sample"]
    )
    drill = f'''<section id="replay"><h2>Replay the late correction</h2>
<p><code>{batch}</code> has the same deposit statement in both snapshots. Choose the journal observation to check why the variance changes.</p>
<fieldset><legend>Journal observation</legend>
<label><input type="radio" name="phase" value="before" checked> Original delivery</label>
<label><input type="radio" name="phase" value="after"> Include the two-day-late corrections</label>
</fieldset>
<p>Signed variance: <strong id="variance" data-before="{prior}" data-after="0" aria-live="polite">{prior:+,} minor units</strong>.</p>
<table><caption>Sample of staged corrections for this batch</caption>
<thead><tr><th scope="col">Event</th><th scope="col">Kind</th><th scope="col">v1 to v2 minor units</th><th scope="col">Correction arrived</th></tr></thead>
<tbody>{rows_html}</tbody></table></section>'''
    return """<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width">
<title>Settlement close replay</title><style>
*{box-sizing:border-box}body{background:#0b1522;color:#e3f0f5;font:1rem/1.45 system-ui;margin:0}
main{max-width:60rem;margin:auto;padding:clamp(1rem,4vw,3rem)}h1{font-size:clamp(2rem,6vw,4rem);line-height:1.02;margin:1rem 0}
small{color:#9acbd4;letter-spacing:.13em;text-transform:uppercase}p{color:#bdd1dc}details{margin:.45rem 0;padding:.7rem;background:#16283c;border-radius:.4rem}
summary{cursor:pointer;display:list-item}summary b{color:#a7dadf}summary span{color:#f1b75e;margin:.1rem .6rem}label{display:block;margin:1.3rem 0}
fieldset{border:1px solid #799cad}fieldset label{margin:.4rem 0}table{text-align:left;border-spacing:.35rem}caption{text-align:left;color:#bdd1dc}td,th{overflow-wrap:anywhere}select{background:#172e49;color:white;border:1px solid #799cad;padding:.4rem;border-radius:.3rem}code{overflow-wrap:anywhere}
</style><main><small>Payments engineering lab · Synthetic data · Local DuckDB</small><h1>Settlement close replay</h1>
<p>The independent journal oracle and warehouse reconcile in integer minor units. Select an exception and expand it to inspect the journal, statement and late arrival.</p>
""" + drill + (history_html(report["approved_close_drill"]) if "approved_close_drill" in report else "") + """<h2>Collected processor closes</h2><label>Filter closes <select id="filter"><option value="all">All closes</option><option value="variance">Signed variances</option>
<option value="quarantine">Quarantined source</option><option value="missing_statement">Missing statement</option><option value="balanced">Balanced closes</option></select></label>
<p id="shown" aria-live="polite"></p>""" + "".join(rows) + """</main>
<script>const f=document.querySelector("#filter"),rows=[...document.querySelectorAll("details[data-status]")];
function filter(){let n=0;for(const r of rows){r.hidden=f.value!=="all"&&r.dataset.status!==f.value;if(!r.hidden)n++}
document.querySelector("#shown").textContent=n+" closes shown";} f.addEventListener("change",filter);filter();
const v=document.querySelector("#variance"),num=new Intl.NumberFormat("en-US",{signDisplay:"exceptZero"});
document.querySelectorAll('[name="phase"]').forEach(r=>r.addEventListener("change",()=>{
v.textContent=num.format(Number(v.dataset[r.value]))+" minor units";}));</script></html>
"""


def worker(database, path, run_id, fault=None):
    cmd = [sys.executable, "-m", "recon", "apply", str(database), str(path), run_id]
    if fault:
        cmd += ["--fault", fault]
    return subprocess.Popen(cmd)


def run_demo(output, count, seed):
    output = Path(output).resolve()
    output.mkdir(parents=True, exist_ok=False)
    began = time.perf_counter()
    originals, late, statements, latest, expected_diffs = fixture(count, seed)
    oracle = [payload(latest[key]) for key in sorted(latest)]
    initial_file, late_file = output / "base.parquet", output / "late.parquet"
    parquet(initial_file, originals)
    parquet(late_file, late)
    primary, reversed_db, concurrent = (output / f"{k}.duckdb" for k in ("primary", "reversed", "concurrent"))
    for db in (primary, reversed_db, concurrent):
        init(db, statements)
    require(apply(primary, initial_file, "base"), "base application missing")
    initial = snapshot(primary)
    initial_closes = {row[0]: row[6] for row in initial[2]}
    for fault in ("after-stage", "after-merge"):
        require(worker(primary, late_file, "late", fault).wait() == 74, f"{fault} did not interrupt")
        restored = snapshot(primary)
        require(restored == initial, f"{fault} advanced visible state")
    require(apply(primary, late_file, "late"), "late step missing")
    require(not apply(primary, late_file, "late"), "same manifest replay re-applied")
    try:
        apply(primary, initial_file, "late")
    except ValueError as e:
        require("different manifest" in str(e), "unexpected run binding failure")
    else:
        raise RuntimeError("run id accepted another manifest")
    for db, jobs in ((reversed_db, [(late_file, "late"), (initial_file, "base")]),
                     (concurrent, [(initial_file, "base"), (late_file, "late")])):
        if db == concurrent:
            workers = [worker(db, source, run) for source, run in jobs]
            require(all(code == 0 for code in [p.wait() for p in workers]), "overlap worker failed")
        else:
            for source, run in jobs:
                apply(db, source, run)
    final = snapshot(primary)
    for db in (reversed_db, concurrent):
        require(snapshot(db) == final, "order or overlap changed canonical bytes, exceptions or run ledger")
    events, quarantined, closes, runs, digest = final
    require(events == oracle, "canonical row mismatch against independent journal oracle")
    actual = {row[0]: row[6] for row in closes if row[6] not in (None, 0)}
    require(actual == expected_diffs, f"signed variance mismatch: {actual}")
    require(quarantined == [("evt-000000", 2, 2)], "conflicting source versions not quarantined")
    reopen = [row[0] for row in closes if row[7] == 2 and row[6] == 0 and initial_closes[row[0]] != 0
              and row[8] == "balanced"]
    require(bool(reopen), "fixture should show late correction resolving a close")
    corrections = [{"event": event.event_id, "kind":event.kind, "first":event.cents,
                    "latest":latest[event.event_id].cents, "arrival":latest[event.event_id].ingested_day}
                   for event in originals if event.batch == reopen[0] and latest[event.event_id].version == 2]
    approval_drill = run_history_drill(output, parquet, worker)
    report = {
        "seed": seed, "engine": duckdb.__version__, "python": platform.python_version(),
        "platform": platform.platform(), "runtime_seconds": round(time.perf_counter() - began, 3),
        "approved_close_drill": approval_drill,
        "canonical_events": len(events), "extra_deliveries": len(late), "signed_variances": actual,
        "quarantined": quarantined, "canonical_sha256": digest, "completed_manifests": runs,
        "late_reconciliation_example": {"batch": reopen[0], "prior_variance": initial_closes[reopen[0]],
                                        "latest_variance": 0, "arrival_lag_days": 2},
        "verified": ["same-run replay", "manifest binding", "process crash after stage",
                    "process crash after merge", "reversed manifest order", "overlap single writer",
                    "exact independent oracle", "signed statement variances"],
        "close_rows": closes, "initial_closes": initial_closes, "initial_close_rows": initial[2], "late_source_sample": corrections[:4],
    }
    (output / "report.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    (output / "index.html").write_text(report_html(report), encoding="utf-8")
    print(json.dumps({k: v for k, v in report.items() if k not in ("close_rows", "initial_closes", "initial_close_rows")}, indent=2))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="cmd", required=True)
    demo = sub.add_parser("demo")
    demo.add_argument("--output", default="out")
    demo.add_argument("--count", type=int, default=100_000)
    demo.add_argument("--seed", type=int, default=173)
    run = sub.add_parser("apply")
    run.add_argument("db")
    run.add_argument("parquet")
    run.add_argument("run_id")
    run.add_argument("--fault", choices=("after-stage", "after-merge", "after-history"))
    history = sub.add_parser("history", help="Print a settlement close and its approval history")
    approve = sub.add_parser("sign-off", help="Sign off a balanced close at a specific revision")
    for command in (history, approve):
        command.add_argument("db")
        command.add_argument("batch")
        command.add_argument("processor")
        command.add_argument("currency")
    approve.add_argument("revision", type=int)
    approve.add_argument("reviewer")
    approve.add_argument("reason")
    args = parser.parse_args()
    if args.cmd == "demo":
        run_demo(args.output, args.count, args.seed)
    elif args.cmd == "apply":
        apply(args.db, args.parquet, args.run_id, args.fault)
    elif args.cmd == "history":
        print(json.dumps(timeline(args.db, args.batch, args.processor, args.currency), indent=2))
    else:
        try:
            recorded = sign_off(args.db, args.batch, args.processor, args.currency,
                                args.revision, args.reviewer, args.reason)
        except ValueError as error:
            parser.exit(1, f"Sign-off rejected: {error}\n")
        print(json.dumps({"recorded": recorded, "revision": args.revision}))


if __name__ == "__main__":
    main()
