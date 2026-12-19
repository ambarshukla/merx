"""What the ingest pipeline fetches, derived from the contracts (D-035).

A Data Factory Copy activity fetches one URL and writes its bytes, unchanged, to a
file. That fits every source published as a whole file at a stable address: EIA's
spreadsheets, the CFTC's yearly archives, the World Bank's Pink Sheet. It does not fit
the sources merx assembles from several calls (Elexon and the carbon intensity API cap
the window they serve, so a month is walked in chunks and merged), nor the EIA API,
which needs a key in the query string. The chunked sources are fetched by the
notebook `nb_fetch_api` with merx's own fetch code (D-038); the EIA API still arrives
only through the raw history copied from the main system, until its key has a vault.

Each entry names where the bytes go: `raw/<provider>/<dataset>/[<partition>/]`, the
raw zone's own layout, so a path means the same thing in the lakehouse as on disk. A
yearly source's `{year}` is left in both the URL and the folder; the pipeline puts in
the current year when it runs, which is the partition a daily refresh fetches.
"""

from __future__ import annotations

import json
from collections import defaultdict
from pathlib import PurePosixPath
from urllib.parse import urlsplit

from merx.contracts import Contract
from merx.contracts.model import YearlyPartitions
from merx.sources.partitions import CHUNKED_FETCH

#: Formats whose raw file is exactly the bytes at one URL.
WHOLE_FILE_FORMATS = frozenset({"eia_hist_xls", "cftc_disaggregated", "worldbank_pink_sheet"})
#: Formats the notebook fetcher assembles from several calls.
NOTEBOOK_FORMATS = frozenset(CHUNKED_FETCH)
#: Formats not fetched on Fabric yet, with the reason.
NOT_FETCHED = {"eia_api_v2": "needs an API key, which belongs in a key vault"}


def fetched_by(contract: Contract) -> str:
    """How Fabric gets a contract's raw files: `copy`, `notebook`, or `not yet`."""
    fmt = contract.source.format
    if fmt in WHOLE_FILE_FORMATS:
        return "copy"
    if fmt in NOTEBOOK_FORMATS:
        return "notebook"
    if fmt in NOT_FETCHED:
        return "not yet"
    raise ValueError(f"{contract.id}: format {fmt} has no route into Fabric")


def connection_name(host: str) -> str:
    """The display name of the tenant-level connection for one host."""
    return f"merx-http-{host}"


def copy_sources(contracts: list[Contract]) -> dict[str, list[dict[str, str]]]:
    """Host -> the files to fetch from it, in a stable order."""
    by_host: dict[str, list[dict[str, str]]] = defaultdict(list)
    for contract in sorted(contracts, key=lambda c: c.id):
        source = contract.source
        if source.format not in WHOLE_FILE_FORMATS:
            continue
        partitions = source.partitions
        if partitions is not None and not isinstance(partitions, YearlyPartitions):
            raise ValueError(f"{contract.id}: only yearly partitions can be fetched by copy")
        url = urlsplit(source.url)
        folder = f"raw/{source.provider}/{contract.id}"
        if partitions is not None:
            folder += "/{year}"
        by_host[url.netloc].append(
            {
                "dataset": contract.id,
                "relative_url": url.path + (f"?{url.query}" if url.query else ""),
                "folder": folder,
                # The raw zone names files by the URL's own suffix (merx.store.raw).
                "suffix": PurePosixPath(url.path).suffix or ".bin",
            }
        )
    return dict(by_host)


def as_parameter_default(entries: list[dict[str, str]]) -> str:
    """A JSON array written so it can sit inside a JSON string in the pipeline file:
    the parameter is a string, and the pipeline reads it back with `@json(...)`."""
    return json.dumps(json.dumps(entries))[1:-1]
