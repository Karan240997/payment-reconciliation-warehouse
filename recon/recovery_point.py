"""Pair a two-successor settlement input bundle with a separately retained registry receipt."""
import argparse
from contextlib import closing, contextmanager
from hashlib import sha256
import errno
import json
import os
from pathlib import Path
import shutil
import sqlite3
import stat
from tempfile import TemporaryDirectory
from time import monotonic_ns, sleep
from zipfile import BadZipFile, ZipFile, ZIP_DEFLATED

import duckdb

from .store import writer_lock
from .capture_staging import capture_stage, clean_stages
from . import authority_restore
from .authority_store import current
from .restatement_fork import inventory_pin, select

RUNS = ("base", "late", "offset", "usd-offset")
BOOKS = {"mesa": (2, "mesa-book-v2"), "orbit": (1, "orbit-usd-book")}
PUBLICATIONS = ("original.json", "first.json", "combined.json")
DATA = ("ledger.duckdb", *PUBLICATIONS, *(f"{name}.parquet" for name in RUNS))
STATEMENTS = tuple(stem + ext for _, stem in BOOKS.values() for ext in (".json", ".sig"))
MEMBERS = (*DATA, *STATEMENTS, "registry.json")


def digest(stream):
    hash_ = sha256()
    while block := stream.read(1 << 20):
        hash_.update(block)
    return hash_.hexdigest()


def reserve_publisher(db, deadline_ns):
    if deadline_ns is None:
        db.execute("BEGIN IMMEDIATE")
        return
    while True:
        try:
            db.execute("BEGIN IMMEDIATE")
            return
        except sqlite3.OperationalError as error:
            if getattr(error, "sqlite_errorcode", 0) & 255 != sqlite3.SQLITE_BUSY:
                raise
        remaining = deadline_ns - monotonic_ns()
        if remaining <= 0:
            raise TimeoutError("registry_lock_timeout")
        sleep(min(remaining, 10_000_000) / 1_000_000_000)
        if monotonic_ns() >= deadline_ns:
            raise TimeoutError("registry_lock_timeout")


@contextmanager
def reserved(folder, registry, ledger_wait_ms=None, reservation_wait_ms=None):
    deadline = None
    if reservation_wait_ms is not None:
        if type(reservation_wait_ms) is not int or reservation_wait_ms < 0:
            raise ValueError("reservation_wait_ms_must_be_nonnegative_integer")
        if ledger_wait_ms is not None:
            raise ValueError("conflicting_lock_budgets")
        deadline = monotonic_ns() + reservation_wait_ms * 1_000_000
    # Fixed acquisition order: file writers, then authority publishers.
    with writer_lock(folder / "ledger.duckdb", wait_ms=ledger_wait_ms, deadline_ns=deadline):
        uri = registry.resolve().as_uri() + "?mode=rw"
        with closing(sqlite3.connect(uri, uri=True, timeout=10 if deadline is None else 0)) as db:
            if reservation_wait_ms and monotonic_ns() >= deadline:
                raise TimeoutError("registry_lock_timeout")
            reserve_publisher(db, deadline)
            if (folder / "ledger.duckdb.wal").exists():
                raise ValueError("ledger_requires_checkpoint")
            yield


def boundary(folder, statements, registry):
    files = {}
    for base, names in ((folder, DATA), (statements, STATEMENTS)):
        for name in names:
            with (base / name).open("rb") as source:
                files[name] = digest(source)
    return dict(version=1, registry=authority_restore.receipt(registry), files=files)


def acknowledge(folder, statements, registry, *, ledger_wait_ms=None, reservation_wait_ms=None):
    with reserved(folder, registry, ledger_wait_ms, reservation_wait_ms):
        return boundary(folder, statements, registry)


def capture_requested(folder, statements, registry, destination, request, *, ledger_wait_ms=None, reservation_wait_ms=None):
    with reserved(folder, registry, ledger_wait_ms, reservation_wait_ms):
        if boundary(folder, statements, registry) != request:
            raise ValueError("requested_boundary_changed")
        # A queued retry need not recompress a bundle that already won publication.
        # capture() still uses an exclusive link for writers outside this lock.
        if os.path.lexists(destination):
            raise FileExistsError(errno.EEXIST, os.strerror(errno.EEXIST), destination)
        return capture(folder, statements, registry, destination)


def capture(folder, statements, registry, destination):
    """Capture offline financial files; retain the returned receipt outside the backup."""
    if (folder / "ledger.duckdb.wal").exists():
        raise ValueError("ledger_requires_checkpoint")
    with capture_stage(destination) as work:
        registry_pin = authority_restore.receipt(registry)
        authority_restore.snapshot(registry, work / "registry.json")
        checked = work / "checked.sqlite"
        authority_restore.restore(work / "registry.json", registry_pin, checked)
        documents = [(folder / name).read_bytes() for name in PUBLICATIONS]
        parent, *heads = [sha256(raw).hexdigest() for raw in documents]
        inventory = inventory_pin(parent, heads)
        current(checked, inventory)
        archive = work / "financial.zip"
        with ZipFile(archive, "w", compression=ZIP_DEFLATED) as z:
            for name in DATA:
                z.write(folder / name, name)
            for name in STATEMENTS:
                z.write(statements / name, name)
            z.write(work / "registry.json", "registry.json")
        with archive.open("rb") as source:
            archive_pin = digest(source)
        os.link(archive, destination)
    return dict(version=1, inventory=inventory, registry=registry_pin, archive=archive_pin)


def recover_receipt(archive, request):
    """Verify a published bundle against its independently retained boundary."""
    if (not isinstance(request, dict) or type(request.get("version")) is not int
            or request["version"] != 1 or not isinstance(request.get("files"), dict)
            or set(request["files"]) != set((*DATA, *STATEMENTS))
            or not isinstance(request.get("registry"), str)):
        raise ValueError("invalid_recovery_request")
    before = archive.lstat()
    if not stat.S_ISREG(before.st_mode):
        raise ValueError("expected_regular_archive")
    with archive.open("rb") as source, TemporaryDirectory() as temp:
        if not os.path.samestat(before, os.fstat(source.fileno())):
            raise ValueError("recovery_archive_changed")
        archive_pin = digest(source)
        source.seek(0)
        with ZipFile(source) as bundle:
            if sorted(bundle.namelist()) != sorted(MEMBERS):
                raise ValueError("recovery_inventory_mismatch")
            for name, expected in request["files"].items():
                with bundle.open(name) as member:
                    if digest(member) != expected:
                        raise ValueError("requested_file_mismatch: " + name)
            snapshot = Path(temp) / "registry.json"
            with bundle.open("registry.json") as member, snapshot.open("xb") as target:
                shutil.copyfileobj(member, target)
        checked = Path(temp) / "checked.sqlite"
        authority_restore.restore(snapshot, request["registry"], checked)
        parent, *heads = [request["files"][name] for name in PUBLICATIONS]
        inventory = inventory_pin(parent, heads)
        current(checked, inventory)
        after = archive.lstat()
        if (not os.path.samestat(before, after) or before.st_size != after.st_size
                or before.st_ctime_ns != after.st_ctime_ns):
            raise ValueError("recovery_archive_changed")
    return dict(version=1, inventory=inventory, registry=request["registry"], archive=archive_pin)


def replay(archive, receipt, head, as_of):
    if receipt.get("version") != 1:
        raise ValueError("unknown_recovery_point")
    with TemporaryDirectory() as tmp:
        folder = Path(tmp)
        with archive.open("rb") as source:
            if digest(source) != receipt["archive"]:
                raise ValueError("recovery_archive_mismatch")
            source.seek(0)
            with ZipFile(source) as z:
                if sorted(z.namelist()) != sorted(MEMBERS):
                    raise ValueError("recovery_inventory_mismatch")
                for name in MEMBERS:
                    with z.open(name) as member, (folder / name).open("xb") as dest:
                        shutil.copyfileobj(member, dest)
        registry = folder / "verified.sqlite"
        authority_restore.restore(folder / "registry.json", receipt["registry"], registry)
        inventory = receipt["inventory"]
        journal, pin = current(registry, inventory)
        parent, *candidates = [folder / name for name in PUBLICATIONS]
        books = {issuer: (v, folder / (stem + ".json"), folder / (stem + ".sig"))
                 for issuer, (v, stem) in BOOKS.items()}
        manifests = {name: folder / (name + ".parquet") for name in RUNS}
        return select(folder / "ledger.duckdb", parent, candidates, inventory, head,
                      manifests, books, authority=(journal, pin, as_of))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    save = commands.add_parser("capture")
    for arg in ("folder", "statements", "registry", "archive"):
        save.add_argument(arg, type=Path)
    save.add_argument("--request", type=Path)
    ack = commands.add_parser("acknowledge")
    for arg in ("folder", "statements", "registry"):
        ack.add_argument(arg, type=Path)
    for command in (save, ack):
        budgets = command.add_mutually_exclusive_group()
        budgets.add_argument("--reservation-wait-ms", type=int, help="combined ledger and publisher acquisition budget in milliseconds")
        budgets.add_argument("--ledger-wait-ms", type=int,
                             help="ledger-lock acquisition budget in milliseconds (default: wait indefinitely)")
    clean = commands.add_parser("clean-stages")
    clean.add_argument("archive", type=Path)
    recover = commands.add_parser("recover-receipt")
    recover.add_argument("archive", type=Path)
    recover.add_argument("request", type=Path)
    load = commands.add_parser("replay")
    load.add_argument("archive", type=Path)
    load.add_argument("receipt", type=Path)
    load.add_argument("head")
    load.add_argument("as_of")
    args = parser.parse_args()
    try:
        if args.command == "acknowledge":
            result = acknowledge(args.folder, args.statements, args.registry, ledger_wait_ms=args.ledger_wait_ms,
                                 reservation_wait_ms=args.reservation_wait_ms)
        elif args.command == "capture" and args.request is not None:
            result = capture_requested(args.folder, args.statements, args.registry, args.archive,
                                       json.loads(args.request.read_bytes()), ledger_wait_ms=args.ledger_wait_ms,
                                       reservation_wait_ms=args.reservation_wait_ms)
        elif args.command == "capture":
            if args.ledger_wait_ms is not None:
                raise ValueError("ledger_wait_requires_request")
            if args.reservation_wait_ms is not None:
                raise ValueError("reservation_wait_requires_request")
            result = capture(args.folder, args.statements, args.registry, args.archive)
        elif args.command == "clean-stages":
            result = clean_stages(args.archive)
        elif args.command == "recover-receipt":
            result = recover_receipt(args.archive, json.loads(args.request.read_bytes()))
        else:
            result = replay(args.archive, json.loads(args.receipt.read_bytes()), args.head, args.as_of)
    except (ValueError, KeyError, OSError, BadZipFile, sqlite3.Error, duckdb.Error) as error:
        print(json.dumps({"status": "rejected", "reason": str(error)}))
        raise SystemExit(1)
    print(json.dumps(result, indent=2))
