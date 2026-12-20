# merx on Microsoft Fabric

The same raw zone and the same parsers as the main system, run on Microsoft Fabric: a
lakehouse in OneLake, Spark notebooks, and a Data Factory pipeline. The main system
stays as it is; this is a second runtime for the engine's first steps, checked against
the first one row for row.

```
public sources ──(pl_merx_ingest: Copy activities + nb_fetch_api)──▶ Files/raw/…  ◀── raw history (upload-raw)
                                                          │
                                         nb_bronze (merx's own readers on Spark executors)
                                                          ▼
                                   bronze.raw_files   bronze.observations (every version)
                                                          │
                          nb_staged (newest direct file)        nb_pit (every version, replayed)
                                          ▼                                      ▼
                                   silver.staged                            silver.pit
                                          └──────────────┬───────────────────────┘
                                   nb_checks (merx's own checks and gate, DuckDB in env_merx)
                                                         ▼
                         gold.check_results   gold.publications   gold.published
                        (each stage compared with the main system: staged, pit, checks)
```

| Item | What it is |
|---|---|
| `lh_merx` | A lakehouse with schemas. `Files/raw` mirrors the raw zone's layout; `Files/code` holds merx's code zip, contracts and reference files; `Files/meta` holds the main system's manifest and staged export. |
| `nb_bronze` | Parses each raw file once with `merx.engine.formats` and appends to `bronze.raw_files` and `bronze.observations`. Incremental and rerunnable. |
| `nb_staged` | Rebuilds `silver.staged` (the newest direct download per dataset and partition) and, when the export is present, compares it with the main system. |
| `nb_fetch_api` | Fetches what a Copy activity cannot, with merx's own fetch code: the sources that cap their date range (Elexon, carbon intensity), one file per source for the current month, and the EIA API, whose key it reads from a key vault at run time. |
| `nb_pit` | Rebuilds `silver.pit`, every version of every value with when it was known and how it ended, from `bronze.observations`, and compares it with merx's own replay of the same raw files. |
| `nb_checks` | Runs every contract's checks and the publish gate with merx's own code (`merx.engine.assess`) in DuckDB, into `gold.check_results`, `gold.publications` and `gold.published`; compares them with the same code run over the main system's exports. |
| `env_merx` | A Fabric environment installing DuckDB for `nb_checks`; published by `deploy` only when its files change. |
| `pl_merx_ingest` | One ForEach per host fetches every whole-file source into `Files/raw`, `nb_fetch_api` fetches the date-range APIs and the EIA API, then bronze, staged and pit run, then the checks and gate. A failed fetch still fails the run (D-041). The file lists are generated from the contracts at deploy time. |

What the pipeline fetches and what it does not is explained in
[`sources.py`](src/merx_fabric/sources.py); the design choices are D-034 to D-042 in
[`docs/DECISIONS.md`](../docs/DECISIONS.md).

## Running it

From the repository root, with the main package's virtual environment:

```bash
pip install -e fabric          # adds msal, msal-extensions, requests
# .env: MERX_FABRIC_WORKSPACE, MERX_FABRIC_CAPACITY, MERX_FABRIC_KEY_VAULT (see .env.example)
python -m merx_fabric.cli login          # browser sign-in, cached and encrypted at rest
python -m merx_fabric.cli setup          # workspace, lakehouse, one HTTP connection per host
python -m merx_fabric.cli upload-code    # merx's code, contracts, reference files, settings.json
python -m merx_fabric.cli upload-raw <data dir>   # raw/, its manifest, staged, history, checks
python -m merx_fabric.cli deploy         # environment, notebooks and the pipeline
python -m merx_fabric.cli run nb_bronze
python -m merx_fabric.cli run nb_staged
python -m merx_fabric.cli run nb_pit
python -m merx_fabric.cli run nb_checks
python -m merx_fabric.cli parity         # silver.staged, silver.pit and the checks against the main system
python -m merx_fabric.cli run pl_merx_ingest      # today's files, then bronze and silver
```

The capacity must be running; the tool reports its state and never starts or stops it.

The EIA API key lives in an Azure key vault (D-040). Create one with role-based access,
give the account that runs the notebooks the *Key Vault Secrets User* role on it (or
*Secrets Officer*, to also add the secret), add the key as a secret named `eia-api-key`,
and put the vault's name in `MERX_FABRIC_KEY_VAULT` before `upload-code`.
After a change to the contracts, `render` regenerates the pipeline file (a test fails
until it is in step) and `deploy` sends it.
