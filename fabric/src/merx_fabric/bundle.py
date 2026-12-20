"""What the lakehouse needs besides raw files: merx's own code, and the main system's
records of what it holds.

**Code (D-034).** The bronze notebook parses raw files with merx's own readers rather
than re-implementing five file formats in Spark. Those readers are pure Python
(pydantic, PyYAML, openpyxl and xlrd, all present in the Fabric Spark runtime), so
the package's source goes up as one zip that the notebook puts on the import path of
the driver and every executor. Contracts and reference files go up beside it, so the
notebook reads the same configuration the main system runs on.

**Settings (D-040).** `settings.json` beside the code tells the fetch notebook where its
secrets live: the key vault's address, and for each environment variable a contract
reads its key from, the name of the vault secret holding it. Names only, never a value;
the address comes from the environment rather than the repository.

**Records.** Two exports from the main system's DuckDB database:

* `meta.raw_manifest`, one JSON line per raw file. It is the only place a file's
  origin is recorded (a direct download or a dated copy from a web archive), which the
  knowledge-time rule depends on (D-029).
* every `staged.<dataset>` table as one Parquet file, the expected answer for the
  parity check: bronze must reproduce exactly what the main system staged from the
  same raw files.

And one export computed rather than copied: the point-in-time history of every dataset,
replayed by `merx.engine.pit` from the same raw files (D-039). Computed, because the
main system's own `pit` tables can lag its raw zone (D-037); what Fabric must match is
what merx's replay makes of these files.

And, from those two exports, the checks and the gate (D-042): every contract's checks run
with `merx.engine.assess` over the expected staged rows and history, on a stated day, so
`nb_checks` can run the same code over the same files on Fabric and compare answers. The
main system's accepted withdrawals go up with them: they are decisions people made, and
the `no_withdrawals` check reads them.
"""

from __future__ import annotations

import io
import json
import zipfile
from collections.abc import Callable
from datetime import date, datetime
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from merx.config import CONTRACTS_DIR, REFERENCE_DIR, REPO_ROOT
from merx.contracts import Contract
from merx.engine import assess
from merx_fabric.onelake import OneLake

CODE_DIR = "Files/code"
SETTINGS_PATH = f"{CODE_DIR}/settings.json"
MANIFEST_PATH = "Files/meta/raw_manifest.jsonl"
EXPECTED_STAGED_PATH = "Files/meta/expected_staged.parquet"
EXPECTED_PIT_PATH = "Files/meta/expected_pit.parquet"
EXPECTED_CHECKS_PATH = "Files/meta/expected_checks.parquet"
ACCEPTED_PATH = "Files/meta/accepted_withdrawals.parquet"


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


def secret_name(env: str) -> str:
    """The vault secret for an environment variable: `EIA_API_KEY` -> `eia-api-key`.
    Secret names allow only letters, digits and hyphens."""
    return env.lower().replace("_", "-")


def settings(contracts: list[Contract], key_vault: str | None) -> dict:
    """What the fetch notebook needs to find its keys: the vault and the secret names."""
    envs = sorted({c.source.api_key_env for c in contracts if c.source.api_key_env})
    return {
        "key_vault_url": f"https://{key_vault}.vault.azure.net/" if key_vault else None,
        "secrets": {env: secret_name(env) for env in envs},
    }


def upload_code(
    lake: OneLake,
    contracts: list[Contract],
    key_vault: str | None,
    log: Callable[[str], None] = print,
) -> int:
    sent = lake.upload_bytes(code_zip(), f"{CODE_DIR}/merx.zip")
    log(f"  {CODE_DIR}/merx.zip: {sent:,} bytes")
    lake.upload_bytes(json.dumps(settings(contracts, key_vault), indent=2).encode(), SETTINGS_PATH)
    log(f"  {SETTINGS_PATH}: key vault {'set' if key_vault else 'not set'}")
    files = 2
    for directory, pattern in ((CONTRACTS_DIR, "*.yaml"), (REFERENCE_DIR, "*.csv")):
        for path in sorted(directory.glob(pattern)):
            lake.upload(path, f"{CODE_DIR}/{directory.name}/{path.name}")
            files += 1
    log(f"  {files - 2} contract and reference files")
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


PIT_COLUMNS = (
    "measure",
    "valid_date",
    "period",
    "valid_time_utc",
    "value",
    "known_from_utc",
    "known_to_utc",
    "ended_by",
    "raw_path",
    "origin",
)


def expected_pit(data_dir: Path, contracts: list, out: Path) -> tuple[int, int]:
    """Replay every contract's raw files with merx's own `pit.replay` and write all the
    versions to one Parquet file. Returns (rows, files left out as unreadable)."""
    from merx.engine import pit
    from merx.store.raw import RawZone

    zone = RawZone(data_dir)
    columns: dict[str, list] = {"dataset_id": [], **{c: [] for c in PIT_COLUMNS}}
    unreadable: list[tuple[str, str]] = []
    for contract in sorted(contracts, key=lambda c: c.id):
        for row in pit.replay(contract, zone, unreadable):
            columns["dataset_id"].append(contract.id)
            for name, value in zip(PIT_COLUMNS, row, strict=True):
                columns[name].append(value)
    types = {
        "dataset_id": pa.string(),
        "measure": pa.string(),
        "valid_date": pa.date32(),
        "period": pa.int32(),
        "valid_time_utc": pa.timestamp("us"),
        "value": pa.float64(),
        "known_from_utc": pa.timestamp("us"),
        "known_to_utc": pa.timestamp("us"),
        "ended_by": pa.string(),
        "raw_path": pa.string(),
        "origin": pa.string(),
    }
    table = pa.table({name: pa.array(values, types[name]) for name, values in columns.items()})
    pq.write_table(table, out)
    return table.num_rows, len(unreadable)


def accepted_withdrawals(database: Path, out: Path) -> int:
    """`ops.accepted_withdrawals` as Parquet (possibly empty); returns its rows."""
    con = duckdb.connect(str(database), read_only=True)
    try:
        withdrawals_table = con.execute(
            "SELECT count(*) FROM information_schema.tables "
            "WHERE table_schema = 'ops' AND table_name = 'accepted_withdrawals'"
        ).fetchone()[0]
        source = (
            "SELECT dataset_id, measure, valid_date, CAST(period AS INTEGER) AS period, "
            "reason, accepted_at_utc FROM ops.accepted_withdrawals"
            if withdrawals_table
            else "SELECT NULL::VARCHAR AS dataset_id, NULL::VARCHAR AS measure, "
            "NULL::DATE AS valid_date, NULL::INTEGER AS period, NULL::VARCHAR AS reason, "
            "NULL::TIMESTAMP AS accepted_at_utc WHERE false"
        )
        con.execute(f"COPY ({source}) TO '{out.as_posix()}' (FORMAT parquet)")
        return con.execute(f"SELECT count(*) FROM '{out.as_posix()}'").fetchone()[0]
    finally:
        con.close()


def expected_checks(
    contracts: list[Contract],
    staged: Path,
    history: Path,
    accepted: Path,
    out: Path,
    as_of: date,
) -> dict[str, int]:
    """Every contract's checks and gate decision over the expected exports, on `as_of`,
    written to `out`; returns the tally of gate statuses."""
    con = duckdb.connect()
    try:
        assess.load_tables(
            con,
            contracts,
            pq.read_table(staged),
            pq.read_table(history),
            pq.read_table(accepted),
        )
        columns: dict[str, list] = {
            "dataset_id": [],
            "check_name": [],
            "severity": [],
            "passed": [],
            "description": [],
            "gate_status": [],
        }
        tally: dict[str, int] = {}
        for contract in sorted(contracts, key=lambda c: c.id):
            rows, decision = assess.assess(con, contract, as_of)
            tally[decision.status] = tally.get(decision.status, 0) + 1
            for row in rows:
                columns["dataset_id"].append(row.dataset_id)
                columns["check_name"].append(row.check_name)
                columns["severity"].append(row.severity)
                columns["passed"].append(row.passed)
                columns["description"].append(row.description)
                columns["gate_status"].append(decision.status)
    finally:
        con.close()
    table = pa.table(columns).append_column(
        "as_of", pa.array([as_of] * len(columns["dataset_id"]), pa.date32())
    )
    pq.write_table(table, out)
    return tally
