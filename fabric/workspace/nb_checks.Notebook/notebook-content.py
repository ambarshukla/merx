# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "environment": {
# META       "environmentId": "{{Environment:env_merx}}",
# META       "workspaceId": "{{workspace.id}}"
# META     }
# META   }
# META }

# MARKDOWN ********************

# # Checks and the publish gate: gold
#
# Every contract lists its checks (not null, unique, range, freshness, balance, no
# withdrawals, anomaly, periods per day, no gaps), and a tier that says what a failed
# check does: tier 1 is blocked from publication, tiers 2 and 3 publish marked `warn`.
# The main system runs those checks as SQL in DuckDB. Rather than write them a second
# time in Spark, this notebook runs **merx's own checks and gate** (`merx.engine.assess`)
# on the driver, in DuckDB, which the workspace environment `env_merx` installs (D-042).
#
# 1. Lay out `silver.staged`, `silver.pit` and the accepted withdrawals the way the main
#    system's database holds them, one table per dataset.
# 2. Run every check of every contract on today's date, and the gate on the results.
# 3. Append every result to `gold.check_results` and every decision to
#    `gold.publications`; replace the published rows of each dataset the gate lets
#    through in `gold.published`. A blocked dataset keeps its previous publication.
#
# When the main system's answer is present (`Files/meta/expected_checks.parquet`, the
# same code run over the same exports on a stated day), the checks are run a second
# time over those exports on that day and compared check by check, wording included.

# CELL ********************

import json
import shutil
import sys
from datetime import UTC, datetime
from pathlib import Path

import duckdb
import pyarrow.parquet as pq
from pyspark.sql import functions as F

spark.conf.set("spark.sql.session.timeZone", "UTC")

LAKEHOUSE = "lh_merx"
workspace = notebookutils.runtime.context["currentWorkspaceName"]
ROOT = f"abfss://{workspace}@onelake.dfs.fabric.microsoft.com/{LAKEHOUSE}.Lakehouse"
STAGED = f"{ROOT}/Tables/silver/staged"
PIT = f"{ROOT}/Tables/silver/pit"
GOLD = f"{ROOT}/Tables/gold"
META = f"{ROOT}/Files/meta"

LOCAL_CODE = "/tmp/merx_code"
shutil.rmtree(LOCAL_CODE, ignore_errors=True)
notebookutils.fs.cp(f"{ROOT}/Files/code", f"file:{LOCAL_CODE}", True)
sys.path.insert(0, f"{LOCAL_CODE}/merx.zip")

from merx.contracts import load_contract
from merx.engine.assess import PIT_COLUMNS, STAGED_COLUMNS, assess, load_tables

CONTRACTS = [load_contract(p) for p in sorted(Path(LOCAL_CODE, "contracts").glob("*.yaml"))]
LOCAL_META = Path("/tmp/merx_meta")
shutil.rmtree(LOCAL_META, ignore_errors=True)
LOCAL_META.mkdir()


def local_parquet(name):
    """A Files/meta Parquet file read on the driver, or None if it is not there."""
    if not notebookutils.fs.exists(f"{META}/{name}"):
        return None
    notebookutils.fs.cp(f"{META}/{name}", f"file:{LOCAL_META / name}")
    return pq.read_table(LOCAL_META / name)


ACCEPTED = local_parquet("accepted_withdrawals.parquet")
if ACCEPTED is None:
    raise RuntimeError("Files/meta/accepted_withdrawals.parquet is missing: run upload-raw")


def run_all(staged, pit, today):
    """Check and gate every contract over the given tables; (check rows, decisions)."""
    con = duckdb.connect()
    load_tables(con, CONTRACTS, staged, pit, ACCEPTED)
    checks, decisions = [], []
    for contract in CONTRACTS:
        rows, decision = assess(con, contract, today)
        checks += rows
        decisions.append((contract, decision))
    con.close()
    return checks, decisions


print(f"{len(CONTRACTS)} contracts; duckdb {duckdb.__version__}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

now = datetime.now(UTC).replace(tzinfo=None)
today = now.date()
staged = spark.read.format("delta").load(STAGED)
pit = spark.read.format("delta").load(PIT)
checks, decisions = run_all(
    staged.select("dataset_id", *STAGED_COLUMNS).toArrow(),
    pit.select("dataset_id", *PIT_COLUMNS).toArrow(),
    today,
)

results = spark.createDataFrame(
    [
        (r.dataset_id, r.check_name, r.severity, r.passed, r.description, r.metadata_json)
        for r in checks
    ],
    "dataset_id string, check_name string, severity string, passed boolean, "
    "description string, metadata_json string",
).withColumns({"as_of": F.lit(today), "checked_at_utc": F.lit(now).cast("timestamp_ntz")})
results.write.format("delta").mode("append").save(f"{GOLD}/check_results")

publications = spark.createDataFrame(
    [(c.id, c.tier, d.status, d.failed, d.missing) for c, d in decisions],
    "dataset_id string, tier int, status string, failed_checks array<string>, "
    "missing_checks array<string>",
).withColumn("attempted_at_utc", F.lit(now).cast("timestamp_ntz"))
publications.write.format("delta").mode("append").save(f"{GOLD}/publications")

passing = {c.id: d.status for c, d in decisions if d.publish}
status = spark.createDataFrame(list(passing.items()), "dataset_id string, quality_status string")
published = staged.join(status, "dataset_id").withColumn(
    "published_at_utc", F.lit(now).cast("timestamp_ntz")
)
writer = published.write.format("delta").mode("overwrite").partitionBy("dataset_id")
if notebookutils.fs.exists(f"{GOLD}/published/_delta_log"):
    # Replace only the datasets published now; a blocked dataset keeps what it had.
    ids = ", ".join(f"'{d}'" for d in sorted(passing))
    writer = writer.option("replaceWhere", f"dataset_id IN ({ids})")
if passing:
    writer.save(f"{GOLD}/published")

tally = {}
for _, d in decisions:
    tally[d.status] = tally.get(d.status, 0) + 1
print(f"gate on {today}: {tally}")
for contract, d in decisions:
    if d.status != "pass":
        print(f"  {contract.id:36} tier {contract.tier} {d.status:8} failed: {d.failed}")
for r in checks:
    if not r.passed:
        print(f"  {r.dataset_id:36} {r.check_name:28} {r.severity:5} {r.description}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Parity: the same code over the main system's exports, on the day its answer was made.
expected = local_parquet("expected_checks.parquet")
if expected is not None:
    as_of = expected.column("as_of")[0].as_py()
    snapshot_checks, snapshot_decisions = run_all(
        local_parquet("expected_staged.parquet"), local_parquet("expected_pit.parquet"), as_of
    )
    gate = {c.id: d.status for c, d in snapshot_decisions}
    fabric = {
        (r.dataset_id, r.check_name, r.severity, r.passed, r.description, gate[r.dataset_id])
        for r in snapshot_checks
    }
    wanted = {
        (
            r["dataset_id"],
            r["check_name"],
            r["severity"],
            r["passed"],
            r["description"],
            r["gate_status"],
        )
        for r in expected.to_pylist()
    }
    result = []
    for d in sorted({row[0] for row in fabric | wanted}):
        mine = {row for row in fabric if row[0] == d}
        theirs = {row for row in wanted if row[0] == d}
        result.append(
            {
                "dataset_id": d,
                "fabric_rows": len(mine),
                "expected_rows": len(theirs),
                "only_fabric": len(mine - theirs),
                "only_expected": len(theirs - mine),
                "status": "match" if mine == theirs else "mismatch",
            }
        )
    notebookutils.fs.put(f"{META}/checks_parity.json", json.dumps(result, indent=1), True)
    mismatched = [r for r in result if r["status"] != "match"]
    print(f"checks parity on {as_of}: {len(result) - len(mismatched)}/{len(result)} match")
    for row in sorted(fabric ^ wanted):
        print(f"  {'fabric ' if row in fabric else 'expected'} {row}")
    if mismatched:
        raise RuntimeError(f"{len(mismatched)} datasets' checks differ from the main system")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
