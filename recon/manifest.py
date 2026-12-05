"""Shared checks over an immutable snapshot of a delivered file."""
from contextlib import contextmanager
import hashlib
from pathlib import Path
from tempfile import TemporaryDirectory


@contextmanager
def manifest_snapshot(source, scratch=None):
    with TemporaryDirectory(dir=scratch) as folder:
        snapshot = Path(folder) / "source.parquet"
        digest = hashlib.sha256()
        with Path(source).open("rb") as src, snapshot.open("xb") as dst:
            for chunk in iter(lambda: src.read(1024 * 1024), b""):
                digest.update(chunk)
                dst.write(chunk)
        yield snapshot, digest.hexdigest()


def register_exact_integer(con):
    con.execute("""
        CREATE TEMP MACRO is_exact_integer(value, converted) AS
            coalesce(converted IS NOT NULL AND CASE WHEN typeof(value) = 'VARCHAR'
                THEN regexp_full_match(trim(value::VARCHAR), '[+-]?[0-9]+([.]0+)?')
                ELSE typeof(value) <> 'BOOLEAN' AND cast_to_type(converted, value) = value
            END, false)
    """)
    con.execute("""
        CREATE TEMP MACRO exact_integer(value, converted, field_name) AS
        CASE WHEN is_exact_integer(value, converted) THEN converted
             ELSE error(field_name || ' must be an exact integer in range') END
    """)
