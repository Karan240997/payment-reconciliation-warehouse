"""Single-writer DuckDB ingestion and idempotent replay over an immutable manifest."""
from contextlib import contextmanager
import fcntl
import hashlib
import json
import os
from pathlib import Path
from time import monotonic_ns, sleep
import duckdb
from .manifest import manifest_snapshot, register_exact_integer
from .history import approve, capture_sources, prepare_history, read_timeline, record_revisions

SCHEMA = Path(__file__).with_name("schema.sql").read_text()
FIELDS = "event_id,version,processor,currency,batch,effective_day,ingested_day,kind,cents"
ECONOMIC = FIELDS.replace("ingested_day,", "")


@contextmanager
def writer_lock(database, *, wait_ms=None, deadline_ns=None):
    """Wait indefinitely by default, or poll the cooperative lock for an integer millisecond budget."""
    if wait_ms is not None and (type(wait_ms) is not int or wait_ms < 0):
        raise ValueError("ledger_wait_ms_must_be_nonnegative_integer")
    if wait_ms is not None and deadline_ns is not None:
        raise ValueError("conflicting_lock_budgets")
    database = Path(database)
    database.parent.mkdir(parents=True, exist_ok=True)
    with database.with_suffix(".writer.lock").open("a") as lock:
        if deadline_ns is None and wait_ms is None:
            fcntl.flock(lock, fcntl.LOCK_EX)
        else:
            deadline = deadline_ns if deadline_ns is not None else monotonic_ns() + wait_ms * 1_000_000
            while True:
                try:
                    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    remaining = deadline - monotonic_ns()
                    if remaining > 0:
                        sleep(min(remaining, 10_000_000) / 1_000_000_000)
                    if monotonic_ns() >= deadline:
                        raise TimeoutError("ledger_lock_timeout") from None
        yield


@contextmanager
def serialized(database):
    with writer_lock(database):
        con = duckdb.connect(str(database))
        try:
            yield con
        finally:
            con.close()


def has_receipt_order(con):
    return bool(con.execute("""SELECT count(*) FROM information_schema.columns
        WHERE table_schema='main' AND table_name='completed_runs' AND column_name='receipt_order'"""
    ).fetchone()[0])


def prepare_receipt_order(con):
    if not has_receipt_order(con):
        # Adding the default in a separate step preserves NULL on pre-upgrade rows.
        con.execute("CREATE SEQUENCE IF NOT EXISTS receipt_order_seq")
        con.execute("ALTER TABLE completed_runs ADD COLUMN receipt_order BIGINT")
        con.execute("ALTER TABLE completed_runs ALTER receipt_order SET DEFAULT nextval('receipt_order_seq')")


def init(database, statements):
    """Create one complete statement contract, or verify an existing contract exactly."""
    requested = {tuple(row) for row in statements}
    if len({row[:3] for row in requested}) != len(requested):
        raise ValueError("conflicting deposits for a processor statement key")
    with serialized(database) as con:
        con.execute("BEGIN")
        try:
            initialized = con.execute(
                "SELECT count(*) FROM information_schema.tables "
                "WHERE table_schema='main' AND table_name='statements'"
            ).fetchone()[0]
            con.execute(SCHEMA)
            prepare_receipt_order(con)
            if not initialized and requested:
                con.executemany("INSERT INTO statements VALUES (?,?,?,?)", list(requested))
            existing = set(con.execute("SELECT * FROM statements").fetchall())
            if existing != requested:
                raise ValueError("processor statement contract differs from existing database")
            con.execute("COMMIT")
        except Exception:
            con.execute("ROLLBACK")
            raise


def apply(database, parquet, run_id, fault=None):
    """Hash actual staged bytes before use. Publication/receipt share one transaction."""
    with manifest_snapshot(parquet, Path(database).parent) as (snap, hexdigest):
        with serialized(database) as con:
            con.execute("BEGIN")
            try:
                prepare_receipt_order(con)
                prepare_history(con)
                con.execute("COMMIT")
            except Exception:
                con.execute("ROLLBACK")
                raise
            old = con.execute("SELECT content_sha FROM completed_runs WHERE run_id=?", [run_id]).fetchone()
            if old is not None:
                if old[0] != hexdigest:
                    raise ValueError("run id reused with a different manifest")
                return False
            con.execute("BEGIN")
            try:
                # DuckDB rounds DECIMAL and floating values when casting to integers.
                # Check the original Parquet value before grouping or recording lineage.
                register_exact_integer(con)
                con.execute("""CREATE TEMP TABLE stage AS
                    SELECT event_id, exact_integer(version, TRY_CAST(version AS INTEGER), 'version') AS version,
                           processor,currency,batch,effective_day,ingested_day,kind,
                           exact_integer(cents, TRY_CAST(cents AS BIGINT), 'cents') AS cents
                    FROM read_parquet(?)""", [str(snap)])
                if fault == "after-stage":
                    os._exit(74)
                capture_sources(con)
                con.execute(f"""INSERT INTO observed ({FIELDS})
                    SELECT {ECONOMIC.split(',effective_day')[0]},effective_day,
                           min(ingested_day),kind,cents FROM stage GROUP BY {ECONOMIC}
                    ON CONFLICT ({ECONOMIC}) DO UPDATE SET
                    ingested_day=least(observed.ingested_day, excluded.ingested_day)""")
                if fault == "after-merge":
                    os._exit(74)
                record_revisions(con, run_id, hexdigest)
                if fault == "after-history":
                    os._exit(74)
                con.execute("INSERT INTO completed_runs(run_id,content_sha) VALUES (?,?)", [run_id, hexdigest])
                con.execute("COMMIT")
            except Exception:
                con.execute("ROLLBACK")
                raise
            return True


def snapshot(database):
    with serialized(database) as con:
        canonical = con.execute(f"SELECT {FIELDS} FROM canonical ORDER BY event_id").fetchall()
        failed = con.execute("SELECT event_id, version, variants FROM quarantined ORDER BY ALL").fetchall()
        closes = con.execute("SELECT * FROM closes ORDER BY batch,processor,currency").fetchall()
        runs = con.execute("SELECT count(*) FROM completed_runs").fetchone()[0]
    canonical = [tuple(cell.isoformat() if hasattr(cell, "isoformat") else cell for cell in row) for row in canonical]
    digest = hashlib.sha256(json.dumps(canonical, separators=(",", ":")).encode()).hexdigest()
    return canonical, failed, closes, runs, digest


def sign_off(database, batch, processor, currency, expected_revision, reviewer, reason):
    """Approve exactly the published, balanced revision under the same writer lock as apply."""
    with serialized(database) as con:
        con.execute("BEGIN")
        try:
            prepare_history(con)
            changed = approve(con, [batch, processor, currency], expected_revision, reviewer, reason)
            con.execute("COMMIT")
            return changed
        except Exception:
            con.execute("ROLLBACK")
            raise


def timeline(database, batch, processor, currency):
    with serialized(database) as con:
        con.execute("BEGIN")
        try:
            prepare_history(con)
            result = read_timeline(con, [batch, processor, currency])
            con.execute("COMMIT")
            return result
        except Exception:
            con.execute("ROLLBACK")
            raise
