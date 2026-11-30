"""Append-only settlement revisions and approval evidence inside the writer transaction."""
import hashlib
import json

KEY = "batch,processor,currency"
TABLE = """
CREATE TABLE IF NOT EXISTS close_history (
 batch VARCHAR NOT NULL, processor VARCHAR NOT NULL, currency VARCHAR NOT NULL, effective_date DATE,
 revision INTEGER NOT NULL, prior_revision INTEGER, action VARCHAR NOT NULL CHECK(action IN ('close','reopen','sign_off')),
 run_id VARCHAR NOT NULL, manifest_sha VARCHAR NOT NULL, sources VARCHAR NOT NULL,
 reviewer VARCHAR NOT NULL, reason VARCHAR NOT NULL, status VARCHAR NOT NULL,
 variance HUGEINT, state_sha VARCHAR NOT NULL, recorded_at TIMESTAMPTZ DEFAULT current_timestamp,
 PRIMARY KEY(batch,processor,currency,revision,action)
)
"""
# Include quarantined variants, and every canonical payload, in the fingerprint. Offsetting
# financial changes or a new source conflict must invalidate sign-off even when net is unchanged.
MEMBERS = """
 SELECT c.*, 'canonical' AS disposition FROM canonical c
 UNION ALL
 SELECT o.*, 'quarantine' AS disposition FROM observed o JOIN quarantined q USING(event_id,version)
"""


def prepare_history(con):
    exists = con.execute("SELECT count(*) FROM information_schema.tables WHERE table_name='close_history'").fetchone()[0]
    if exists:
        return
    con.execute(TABLE)
    receipts = con.execute("SELECT run_id,content_sha FROM completed_runs ORDER BY run_id").fetchall()
    if receipts:
        # Existing databases have no historical sign-offs to reconstruct. Anchor a new,
        # explicitly marked baseline to the digest of their actual committed receipt set.
        receipt_sha = hashlib.sha256(json.dumps(receipts, separators=(",", ":")).encode()).hexdigest()
        con.execute(f"CREATE TEMP TABLE migrated_sources AS SELECT DISTINCT {KEY},event_id,version FROM observed")
        record_revisions(con, "existing-receipt-set", receipt_sha, "migrated_sources",
                         "Baseline from the pre-history database and its committed receipt set")


def capture_sources(con):
    # Ascribe corrections which move an event to both its former and arriving close.
    # The fallback may currently be neither canonical nor quarantined. Scan
    # earlier observations for staged IDs so a newly discovered conflict
    # cannot leave a resurrected previous close's approval falsely current.
    # Affected-key fingerprints below avoid reopening unchanged old keys.
    con.execute(f"""
        CREATE TEMP TABLE manifest_sources AS
        SELECT DISTINCT {KEY},event_id,version FROM stage
        UNION
        SELECT DISTINCT old.batch,old.processor,old.currency,s.event_id,s.version
        FROM observed old JOIN (SELECT DISTINCT event_id,version FROM stage) s USING(event_id)
    """)


def record_revisions(con, run_id, manifest_sha, source_table="manifest_sources", initial_reason="First observed close"):
    if source_table not in ("manifest_sources", "migrated_sources"):
        raise ValueError("unknown history source")
    con.execute(f"""
        WITH touched AS (SELECT DISTINCT {KEY} FROM {source_table}),
        provenance AS (
            SELECT {KEY},to_json(list([event_id,CAST(version AS VARCHAR)] ORDER BY event_id,version)) AS sources
            FROM {source_table} GROUP BY {KEY}
        ), ledger AS (
            SELECT m.* FROM ({MEMBERS}) m JOIN touched USING({KEY})
        ), signatures AS (
            SELECT {KEY},min(effective_day) AS day,
                   sha256(string_agg(to_json(struct_pack(id:=event_id,v:=version,d:=effective_day,
                          available:=ingested_day,k:=kind,a:=cents,s:=disposition)),chr(10)
                          ORDER BY event_id,version,disposition,effective_day,ingested_day,kind,cents)) AS fingerprint
            FROM ledger GROUP BY {KEY}
        ), prior AS (
            SELECT h.* FROM close_history h JOIN touched USING({KEY}) WHERE action<>'sign_off'
            QUALIFY row_number() OVER(PARTITION BY {KEY} ORDER BY revision DESC)=1
        ), changed AS (
            SELECT t.*, coalesce(s.day,p.effective_date) AS day, p.revision AS prior_revision,
                   coalesce(c.status,'empty') AS new_status,c.variance,
                   sha256(to_json(struct_pack(members:=s.fingerprint,deposit:=c.deposit,status:=c.status))) AS state,
                   p.state_sha AS old_state, v.sources
            FROM touched t LEFT JOIN signatures s USING({KEY}) LEFT JOIN closes c USING({KEY})
            LEFT JOIN prior p USING({KEY}) JOIN provenance v USING({KEY})
        )
        INSERT INTO close_history(batch,processor,currency,effective_date,revision,prior_revision,action,
                                  run_id,manifest_sha,sources,reviewer,reason,status,variance,state_sha)
        SELECT {KEY},day,coalesce(prior_revision,0)+1,prior_revision,
               CASE WHEN prior_revision IS NULL THEN 'close' ELSE 'reopen' END,?,?,sources,'warehouse',
               CASE WHEN prior_revision IS NULL THEN ? ELSE 'Source or reconciliation status changed' END,
               new_status,variance,state FROM changed WHERE state IS DISTINCT FROM old_state
    """, [run_id, manifest_sha, initial_reason])


def approve(con, key, revision, reviewer, reason):
    if not reviewer.strip() or not reason.strip():
        raise ValueError("reviewer and reason are required")
    close = con.execute("""
        SELECT revision,status FROM close_history WHERE (batch,processor,currency)=(?,?,?)
        AND action<>'sign_off' ORDER BY revision DESC LIMIT 1
    """, key).fetchone()
    if not close or close[0] != revision:
        raise ValueError("stale or unknown close revision")
    if close[1] != "balanced":
        raise ValueError("only a balanced close may be signed off")
    prior = con.execute("""SELECT reviewer,reason FROM close_history WHERE
        (batch,processor,currency)=(?,?,?) AND revision=? AND action='sign_off'""", [*key, revision]).fetchone()
    if prior:
        if prior == (reviewer, reason):
            return False
        raise ValueError("revision already signed off with different approval")
    con.execute("""INSERT INTO close_history(batch,processor,currency,effective_date,revision,prior_revision,
        action,run_id,manifest_sha,sources,reviewer,reason,status,variance,state_sha)
        SELECT batch,processor,currency,effective_date,revision,prior_revision,'sign_off',run_id,manifest_sha,
               sources,?,?,status,variance,state_sha FROM close_history
        WHERE (batch,processor,currency)=(?,?,?) AND revision=? AND action<>'sign_off'
    """, [reviewer, reason, *key, revision])
    return True


def read_timeline(con, key):
    query = con.execute("""SELECT batch,processor,currency,effective_date,revision,prior_revision,action,
        run_id,manifest_sha,sources,reviewer,reason,status,variance,state_sha FROM close_history
        WHERE (batch,processor,currency)=(?,?,?) ORDER BY revision,(action='sign_off')""", key)
    fields = [d[0] for d in query.description]
    values = [dict(zip(fields, row)) for row in query.fetchall()]
    for row in values:
        row["sources"] = [[event, int(version)] for event, version in json.loads(row["sources"])]
        if row["effective_date"]:
            row["effective_date"] = row["effective_date"].isoformat()
    return values
