# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# MARKDOWN ********************

# # Fetch the sources a Copy activity cannot: the date-range APIs and the EIA API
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
# The EIA API needs a key in its query string. The key lives in a key vault and is read
# here at run time, as the user the notebook runs as (D-040): never in the notebook, the
# pipeline or the lakehouse. `settings.json`, uploaded beside the code, names the vault
# and the secret; the fetch itself is merx's own, which removes the key the API echoes
# back before anything is landed, and an error message is scrubbed of it before it is
# printed. Its raw files are not partitioned: each fetch is the whole series.
#
# A source that fails does not stop the others; the notebook fails at the end, after
# landing what it could, and names each failure.

# CELL ********************

import json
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
from merx.sources import eia_api, http
from merx.sources.partitions import CHUNKED_FETCH, fetch_range, monthly_partition_at

API_KEY_FORMATS = {"eia_api_v2"}
SETTINGS = json.loads(Path(LOCAL_CODE, "settings.json").read_text())
CONTRACTS = [load_contract(p) for p in sorted(Path(LOCAL_CODE, "contracts").glob("*.yaml"))]
FORMATS = set(CHUNKED_FETCH) | API_KEY_FORMATS  # CHUNKED_FETCH is a dict
TO_FETCH = [c for c in CONTRACTS if c.source.format in FORMATS]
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

KEYS = {}  # environment variable name -> key, read once per run


def api_key(contract):
    """The contract's key, from the key vault, as the user this notebook runs as."""
    env = contract.source.api_key_env
    if env not in KEYS:
        vault = SETTINGS["key_vault_url"]
        if not vault:
            raise RuntimeError("no key vault in settings.json: set it, then upload the code")
        KEYS[env] = notebookutils.credentials.getSecret(vault, SETTINGS["secrets"][env])
    return KEYS[env]


def scrub(text):
    for key in KEYS.values():
        text = text.replace(key, "***")
    return text


def get(url):
    return http.fetch(url).content


landed, failed = [], []
for contract in TO_FETCH:
    now = datetime.now(UTC)
    source = contract.source
    partition = monthly_partition_at(contract, now) if source.partitions else None
    try:
        if source.format in API_KEY_FORMATS:
            content = eia_api.fetch_all(
                get, source.url, source.series_key, contract.frequency, api_key(contract)
            )
        else:
            content = fetch_range(contract, get, partition)
    except Exception as e:  # one unreachable source must not stop the others
        failed.append(scrub(f"{contract.id} {partition or ''}: {type(e).__name__}: {e}"))
        continue
    # The fetch time names the file, as in the raw zone: when the bytes arrived.
    fetched = datetime.now(UTC)
    name = f"{fetched:%Y%m%dT%H%M%S%f}Z__fabric.bin"
    local = STAGING / f"{contract.id}.bin"
    local.write_bytes(content)
    folder = f"raw/{source.provider}/{contract.id}" + (f"/{partition}" if partition else "")
    remote = f"{folder}/{name}"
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
