"""Run a contract's checks and apply the publish gate, recording nothing.

The main system checks a staged build inside its staging step and records every result
(`merx.engine.ops`), then publishes through the gate (`merx.engine.publish`). Another
runtime that wants the same answers (the Fabric port, D-042) needs the two decisions
without the bookkeeping: which checks pass on this data today, and what the gate makes
of them. This module is that: the same `run_check` and the same `decide`, against tables
laid out the way the main system's database lays them out.

`load_tables` builds that layout in a DuckDB connection from three long tables, each
with a `dataset_id` column: staged rows, point-in-time versions, and accepted
withdrawals. A dataset with no history gets no `pit` table, exactly as on the main
system before its first replay, so `no_withdrawals` answers "no history yet".
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import date

import duckdb

from merx.contracts import Contract, check_name
from merx.engine import withdrawals
from merx.engine.checks import run_check
from merx.engine.publish import GateDecision, decide
from merx.engine.stage import staged_table

STAGED_COLUMNS = ("measure", "valid_date", "period", "value")
PIT_COLUMNS = (
    "measure",
    "valid_date",
    "period",
    "valid_time_utc",
    "value",
    "known_from_utc",
    "known_to_utc",
)


@dataclass(frozen=True)
class CheckRow:
    dataset_id: str
    check_name: str
    severity: str
    passed: bool
    description: str
    metadata_json: str


def load_tables(
    con: duckdb.DuckDBPyConnection,
    contracts: list[Contract],
    staged: object,
    pit: object,
    accepted: object,
) -> None:
    """Lay out `staged."<id>"`, `pit."<id>"` and `ops.accepted_withdrawals` from three
    long tables (anything DuckDB can scan: Arrow tables, pandas frames)."""
    con.register("_staged_all", staged)
    con.register("_pit_all", pit)
    con.register("_accepted_all", accepted)
    con.execute("CREATE SCHEMA IF NOT EXISTS staged")
    con.execute("CREATE SCHEMA IF NOT EXISTS pit")
    staged_cols = ", ".join(STAGED_COLUMNS)
    pit_cols = ", ".join(PIT_COLUMNS)
    for contract in contracts:
        con.execute(
            f'CREATE OR REPLACE TABLE staged."{contract.id}" AS SELECT {staged_cols} '
            "FROM _staged_all WHERE dataset_id = ?",
            [contract.id],
        )
        (versions,) = con.execute(
            "SELECT count(*) FROM _pit_all WHERE dataset_id = ?", [contract.id]
        ).fetchone()
        if versions:
            con.execute(
                f'CREATE OR REPLACE TABLE pit."{contract.id}" AS SELECT {pit_cols} '
                "FROM _pit_all WHERE dataset_id = ?",
                [contract.id],
            )
    withdrawals.ensure_table(con)
    con.execute(
        "INSERT INTO ops.accepted_withdrawals "
        "SELECT dataset_id, measure, valid_date, period, reason, accepted_at_utc "
        "FROM _accepted_all"
    )
    for name in ("_staged_all", "_pit_all", "_accepted_all"):
        con.unregister(name)


def assess(
    con: duckdb.DuckDBPyConnection, contract: Contract, today: date
) -> tuple[list[CheckRow], GateDecision]:
    """Every check of the contract on its staged table, and the gate's decision."""
    rows = []
    for check in contract.checks:
        outcome = run_check(
            con, staged_table(contract), check, today, contract.id, contract.frequency
        )
        rows.append(
            CheckRow(
                dataset_id=contract.id,
                check_name=check_name(check),
                severity=check.severity,
                passed=outcome.passed,
                description=outcome.description,
                metadata_json=json.dumps(outcome.metadata, default=str, sort_keys=True),
            )
        )
    decision = decide(contract, {r.check_name: (r.passed, r.severity) for r in rows})
    return rows, decision
