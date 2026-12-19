"""Race independent finance publishers and interrupt them at SQLite commit."""
from concurrent.futures import ProcessPoolExecutor
import json
import multiprocessing
from pathlib import Path
import signal
import sqlite3
from tempfile import TemporaryDirectory
import time
import unittest
from unittest.mock import patch

from recon.authority import read_journal
from recon.authority_store import current, publish
from recon.issuer_policy import checkpoint_sha256

DATA = Path(__file__).resolve().parents[1] / "evidence"
BASE = read_journal(DATA / "authority-journal.json")
NEXT = read_journal(DATA / "authority-extension.json")
PINS = read_journal(DATA / "fork-pins.json")
HEADS = {PINS[name]: {"through": f"2026-01-01T00:0{m}:00Z"} for name, m in [("eur_only", 5), ("combined", 7)]}


def put(path, doc, expected=None):
    return publish(path, PINS["inventory"], HEADS, doc, checkpoint_sha256(doc), expected=expected)


def install_barrier(barrier):
    global start_gate
    start_gate = barrier


def contender(path, doc):
    start_gate.wait(timeout=20)
    try:
        return put(path, doc, checkpoint_sha256(BASE))
    except ValueError as exc:
        return str(exc)


def interrupted(path, boundary, pipe):
    def wait():
        pipe.send("ready")
        signal.pause()

    connect = sqlite3.connect
    def watched(*args, **kwargs):
        db = connect(*args, **kwargs)
        db.set_trace_callback(lambda sql: wait() if sql == "COMMIT" else None)
        return db

    if boundary == "before":
        with patch("sqlite3.connect", watched):
            put(path, NEXT, checkpoint_sha256(BASE))
    else:
        put(path, NEXT, checkpoint_sha256(BASE))
        wait()


def race(path, workers):
    context = multiprocessing.get_context("spawn")
    docs = [dict(NEXT, through=f"2026-01-01T00:{12+n:02}:00Z") for n in range(workers)]
    started = time.perf_counter()
    with ProcessPoolExecutor(workers, mp_context=context, initializer=install_barrier,
                             initargs=(context.Barrier(workers),)) as pool:
        futures = [pool.submit(contender, path, doc) for doc in docs]
        outcomes = [f.result(timeout=40) for f in futures]
        elapsed_ms = round(1000 * (time.perf_counter() - started), 3)
    if outcomes.count("published") != 1 or outcomes.count("stale_authority_pin") != workers - 1:
        raise AssertionError(outcomes)
    winner = docs[outcomes.index("published")]
    if current(path, PINS["inventory"]) != (winner, checkpoint_sha256(winner)):
        raise AssertionError("winner differs from persisted document")
    return {"writers": workers, "published": 1, "stale": workers-1, "elapsed_ms": elapsed_ms}


class StoreTests(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / "head.db"
        self.assertEqual(put(self.path, BASE), "published")

    def test_stale_invalid_and_duplicate(self):
        base = checkpoint_sha256(BASE)
        self.assertEqual(put(self.path, BASE), "replayed")
        with self.assertRaisesRegex(ValueError, "authority_history_changed"):
            put(self.path, dict(NEXT, decisions=[]), base)
        self.assertEqual(current(self.path, PINS["inventory"]), (BASE, base))
        self.assertEqual(put(self.path, NEXT, base), "published")
        self.assertEqual(put(self.path, NEXT, base), "replayed")
        with self.assertRaisesRegex(ValueError, "stale_authority_pin"):
            put(self.path, BASE)
        with self.assertRaisesRegex(ValueError, "authority_not_initialized"):
            current(self.path, "other-inventory")

    def test_independent_publishers(self):
        race(self.path, 4)

    def test_crash_before_and_after_commit(self):
        context = multiprocessing.get_context("spawn")
        for boundary, expected in [("before", BASE), ("after", NEXT)]:
            parent, child = context.Pipe(duplex=False)
            with parent, child:
                proc = context.Process(target=interrupted, args=(self.path, boundary, child))
                proc.start()
                try:
                    self.assertTrue(parent.poll(15))
                    self.assertEqual(parent.recv(), "ready")
                finally:
                    proc.kill()
                    proc.join(15)
                self.assertEqual(proc.exitcode, -signal.SIGKILL)
                self.assertEqual(current(self.path, PINS["inventory"]), (expected, checkpoint_sha256(expected)))
        self.assertEqual(put(self.path, NEXT, checkpoint_sha256(BASE)), "replayed")


if __name__ == "__main__":
    with TemporaryDirectory() as tmp:
        results = []
        for n in (2, 4, 8):
            path = Path(tmp) / f"{n}.db"
            put(path, BASE)
            results.append(race(path, n))
        print(json.dumps(results, indent=2))
