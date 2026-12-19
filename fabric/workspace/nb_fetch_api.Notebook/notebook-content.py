# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# MARKDOWN ********************

# # Fetch the sources a Copy activity cannot: the date-range APIs
#
# Elexon (GB power prices) and the carbon intensity API each cap the date range one
# call may ask for, a week and about a month, while merx keeps one raw file per
# calendar month. The main system therefore walks the month in chunks and merges them
# into one document. A Copy activity fetches one URL into one file, so it cannot do
# that; this notebook runs merx's own fetch code instead (D-038), from the same zip
# bronze uses, so the file it lands is the file the main system would have landed.
#
# For each contract whose format is fetched in chunks, it fetches the partition a
# daily refresh fetches (the current month in the contract's own timezone) and writes
# it to `Files/raw/<provider>/<dataset>/<month>/<fetched_at>Z__fabric.bin`, the name
# bronze already accepts as a direct download. Nothing is parsed here: bronze parses
# and quarantines, exactly as for every other file.
#
# The EIA API is not fetched yet: it needs a key, and a key belongs in a vault rather
# than in a notebook.
#
# A source that fails does not stop the others; the notebook fails at the end, after
# landing what it could, and names each failure.

# CELL ********************

import shutil
import sys
from datetime import UTC, datetime
from pathlib import Path

LAKEHOUSE = "lh_merx"
workspace = notebookutils.runtime.context["currentWorkspaceName"]
ROOT = f"abfss://{workspace}@onelake.dfs.fabric.microsoft.com/{LAKEHOUSE}.Lakehouse"

LOCAL_CODE = "/tmp/merx_code"
shutil.rmtree(LOCAL_CODE, ignore_errors=True)
notebookutils.fs.cp(f"{ROOT}/Files/code", f"file:{LOCAL_CODE}", True)
sys.path.insert(0, f"{LOCAL_CODE}/merx.zip")

from merx.contracts import load_contract
from merx.sources import http
from merx.sources.partitions import CHUNKED_FETCH, fetch_range, monthly_partition_at

CONTRACTS = [load_contract(p) for p in sorted(Path(LOCAL_CODE, "contracts").glob("*.yaml"))]
TO_FETCH = [c for c in CONTRACTS if c.source.format in CHUNKED_FETCH]
print(f"{len(TO_FETCH)} of {len(CONTRACTS)} contracts are fetched here")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

STAGING = Path("/tmp/merx_fetch")
shutil.rmtree(STAGING, ignore_errors=True)
STAGING.mkdir()

landed, failed = [], []
for contract in TO_FETCH:
    now = datetime.now(UTC)
    partition = monthly_partition_at(contract, now)
    try:
        content = fetch_range(contract, lambda url: http.fetch(url).content, partition)
    except Exception as e:  # one unreachable source must not stop the others
        failed.append(f"{contract.id} {partition}: {type(e).__name__}: {e}")
        continue
    # The fetch time names the file, as in the raw zone: when the bytes arrived.
    fetched = datetime.now(UTC)
    name = f"{fetched:%Y%m%dT%H%M%S%f}Z__fabric.bin"
    local = STAGING / f"{contract.id}.bin"
    local.write_bytes(content)
    remote = f"raw/{contract.source.provider}/{contract.id}/{partition}/{name}"
    notebookutils.fs.cp(f"file:{local}", f"{ROOT}/Files/{remote}")
    landed.append((remote, len(content)))

for remote, size in landed:
    print(f"landed {remote} ({size:,} bytes)")
if failed:
    raise RuntimeError(f"{len(failed)} of {len(TO_FETCH)} sources not fetched: {failed}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
