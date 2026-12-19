"""What the lakehouse needs besides raw files: merx's own code, and the main system's
records of what it holds.

**Code (D-034).** The bronze notebook parses raw files with merx's own readers rather
than re-implementing five file formats in Spark. Those readers are pure Python
(pydantic, PyYAML, openpyxl and xlrd, all present in the Fabric Spark runtime), so
the package's source goes up as one zip that the notebook puts on the import path of
the driver and every executor. Contracts and reference files go up beside it, so the
notebook reads the same configuration the main system runs on.

**Records.** Two exports from the main system's DuckDB database:

* `meta.raw_manifest`, one JSON line per raw file. It is the only place a file's
  origin is recorded (a direct download or a dated copy from a web archive), which the
  knowledge-time rule depends on (D-029).
* every `staged.<dataset>` table as one Parquet file, the expected answer for the
  parity check: bronze must reproduce exactly what the main system staged from the
  same raw files.
"""

from __future__ import annotations

import io
import json
import zipfile
from collections.abc import Callable
from datetime import datetime
from pathlib import Path

import duckdb

from merx.config import CONTRACTS_DIR, REFERENCE_DIR, REPO_ROOT
from merx_fabric.onelake import OneLake

CODE_DIR = "Files/code"
MANIFEST_PATH = "Files/meta/raw_manifest.jsonl"
EXPECTED_STAGED_PATH = "Files/meta/expected_staged.parquet"


def code_zip(package_dir: Path = REPO_ROOT / "src" / "merx") -> bytes:
    """Every Python module of the `merx` package, zipped with `merx/` at the root."""
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as archive:
        for module in sorted(package_dir.rglob("*.py")):
            relative = module.relative_to(package_dir.parent).as_posix()
            # A fixed timestamp keeps the zip byte-identical when the code has not changed.
            info = zipfile.ZipInfo(relative, date_time=(2026, 1, 1, 0, 0, 0))
            info.compress_type = zipfile.ZIP_DEFLATED
            archive.writestr(info, module.read_bytes())
    return buffer.getvalue()


def upload_code(lake: OneLake, log: Callable[[str], None] = print) -> int:
    sent = lake.upload_bytes(code_zip(), f"{CODE_DIR}/merx.zip")
    log(f"  {CODE_DIR}/merx.zip: {sent:,} bytes")
    files = 1
    for directory, pattern in ((CONTRACTS_DIR, "*.yaml"), (REFERENCE_DIR, "*.csv")):
        for path in sorted(directory.glob(pattern)):
            lake.upload(path, f"{CODE_DIR}/{directory.name}/{path.name}")
            files += 1
    log(f"  {files - 1} contract and reference files")
    return files


def _json_default(value: object) -> str:
    if isinstance(value, datetime):
        return value.isoformat()
    raise TypeError(f"cannot write {type(value).__name__} as JSON")


def manifest_lines(database: Path) -> bytes:
    """`meta.raw_manifest` as JSON lines, one per raw file, oldest first."""
    con = duckdb.connect(str(database), read_only=True)
    try:
        cursor = con.execute(
            "SELECT path, dataset_id, provider, url, fetched_at_utc, sha256, bytes, "
            "partition, origin, archive_url FROM meta.raw_manifest ORDER BY fetched_at_utc, path"
        )
        names = [column[0] for column in cursor.description]
        rows = [dict(zip(names, row, strict=True)) for row in cursor.fetchall()]
    finally:
        con.close()
    return "".join(json.dumps(r, default=_json_default) + "\n" for r in rows).encode()


def expected_staged(database: Path, out: Path) -> int:
    """Union every `staged.<dataset>` table into one Parquet file; returns its rows."""
    con = duckdb.connect(str(database), read_only=True)
    try:
        tables = [
            row[0]
            for row in con.execute(
                "SELECT table_name FROM information_schema.tables "
                "WHERE table_schema = 'staged' ORDER BY table_name"
            ).fetchall()
        ]
        if not tables:
            raise ValueError(f"{database}: no staged tables")
        selects = [
            f"SELECT '{t}' AS dataset_id, measure, valid_date, "
            f"CAST(period AS INTEGER) AS period, CAST(value AS DOUBLE) AS value "
            f'FROM staged."{t}"'
            for t in tables
        ]
        con.execute(f"COPY ({' UNION ALL '.join(selects)}) TO '{out.as_posix()}' (FORMAT parquet)")
        return con.execute(f"SELECT count(*) FROM '{out.as_posix()}'").fetchone()[0]
    finally:
        con.close()
