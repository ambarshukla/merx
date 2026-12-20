"""`merx-fabric`: stand the Fabric workspace up, fill it, run it, check it.

Configuration comes from the environment (`.env` at the repository root is read the
same way the main CLI reads it): `MERX_FABRIC_WORKSPACE` and `MERX_FABRIC_CAPACITY`
name the workspace and the capacity it runs on, `MERX_FABRIC_KEY_VAULT` names the key
vault holding API keys, and `MERX_FABRIC_TOKEN_CACHE` optionally points at an existing
sign-in. The capacity must be running: a paused one
refuses every call that touches data, and starting it is a decision about money, so
this tool only reports its state.

A first run, in order: `login`, `setup`, `upload-code`, `upload-raw <data dir>`,
`deploy`, `run nb_bronze`, `run nb_staged`, `run nb_pit`, `run nb_checks`, `parity`;
after that `run pl_merx_ingest` fetches today's files and rebuilds bronze, silver and
gold in one go.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import tempfile
from datetime import UTC, datetime
from pathlib import Path

from merx.config import load_dotenv
from merx.contracts import load_contracts
from merx.reference import load_reference
from merx_fabric import auth, bundle
from merx_fabric.api import FabricClient, FabricError
from merx_fabric.deploy import WORKSPACE_DIR, deploy
from merx_fabric.onelake import OneLake, plan_upload
from merx_fabric.pipeline import HOSTS, render
from merx_fabric.sources import as_parameter_default, connection_name, copy_sources

LAKEHOUSE = "lh_merx"
PIPELINE_FILE = WORKSPACE_DIR / "pl_merx_ingest.DataPipeline" / "pipeline-content.json"


def _env(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise SystemExit(f"{name} is not set (put it in .env)")
    return value


def _workspace(client: FabricClient) -> str:
    workspace = client.find_workspace(_env("MERX_FABRIC_WORKSPACE"))
    if workspace is None:
        raise SystemExit("the workspace does not exist yet: run `merx-fabric setup`")
    return workspace


def _require_active(client: FabricClient) -> None:
    state = client.capacity_state(_env("MERX_FABRIC_CAPACITY"))
    if state != "Active":
        raise SystemExit(f"the capacity is {state}: resume it first")


def _lake(client: FabricClient, workspace: str) -> OneLake:
    item = client.find_item(workspace, LAKEHOUSE, "Lakehouse")
    if item is None:
        raise SystemExit(f"{LAKEHOUSE} does not exist yet: run `merx-fabric setup`")
    return OneLake(workspace, item.id)


def _sources():
    by_host = copy_sources(load_contracts(load_reference()))

    def lookup(host: str) -> str | None:
        entries = by_host.get(host)
        return as_parameter_default(entries) if entries else None

    return lookup


def cmd_login(args: argparse.Namespace) -> int:
    print(f"signed in as {auth.login(device_code=args.device_code)}")
    return 0


def cmd_status(args: argparse.Namespace) -> int:
    client = FabricClient()
    print(f"signed in:  {auth.signed_in_user()}")
    print(f"capacity:   {client.capacity_state(_env('MERX_FABRIC_CAPACITY'))}")
    workspace = client.find_workspace(_env("MERX_FABRIC_WORKSPACE"))
    print(f"workspace:  {'missing' if workspace is None else 'present'}")
    if workspace:
        for item in sorted(client.items(workspace), key=lambda i: (i.type, i.display_name)):
            print(f"  {item.type:18} {item.display_name}")
    return 0


def cmd_setup(args: argparse.Namespace) -> int:
    client = FabricClient()
    _require_active(client)
    workspace = client.ensure_workspace(_env("MERX_FABRIC_WORKSPACE"), _env("MERX_FABRIC_CAPACITY"))
    client.ensure_lakehouse(workspace, LAKEHOUSE)
    print(f"workspace and {LAKEHOUSE} ready")
    for host in HOSTS.values():
        client.upsert_cloud_connection(
            connection_name(host),
            "HttpServer",
            {"url": f"https://{host}"},
            credential_type="Anonymous",
            creation_method="HttpServer.Contents",
        )
        print(f"connection {connection_name(host)} ready")
    return 0


def cmd_upload_code(args: argparse.Namespace) -> int:
    client = FabricClient()
    _require_active(client)
    bundle.upload_code(
        _lake(client, _workspace(client)),
        load_contracts(load_reference()),
        os.environ.get("MERX_FABRIC_KEY_VAULT") or None,
    )
    return 0


def cmd_upload_raw(args: argparse.Namespace) -> int:
    """Copy a data directory's raw zone, its manifest and its staged tables up."""
    data_dir = Path(args.data_dir)
    database = data_dir / "merx.duckdb"
    if not (data_dir / "raw").is_dir() or not database.is_file():
        raise SystemExit(f"{data_dir} must hold raw/ and merx.duckdb")
    client = FabricClient()
    _require_active(client)
    lake = _lake(client, _workspace(client))

    lines = bundle.manifest_lines(database)
    lake.upload_bytes(lines, bundle.MANIFEST_PATH)
    print(f"manifest: {lines.count(b'\n'):,} raw files recorded")
    with tempfile.TemporaryDirectory() as tmp:
        out = Path(tmp) / "expected_staged.parquet"
        rows = bundle.expected_staged(database, out)
        lake.upload(out, bundle.EXPECTED_STAGED_PATH)
        print(f"expected staged rows: {rows:,}")
        out = Path(tmp) / "expected_pit.parquet"
        print("replaying every dataset's history with merx's own replay ...", flush=True)
        rows, unreadable = bundle.expected_pit(data_dir, load_contracts(load_reference()), out)
        lake.upload(out, bundle.EXPECTED_PIT_PATH)
        print(f"expected history versions: {rows:,} ({unreadable} unreadable files left out)")
        staged_file, history_file = Path(tmp) / "expected_staged.parquet", out
        accepted_file = Path(tmp) / "accepted_withdrawals.parquet"
        rows = bundle.accepted_withdrawals(database, accepted_file)
        lake.upload(accepted_file, bundle.ACCEPTED_PATH)
        print(f"accepted withdrawals: {rows:,}")
        out = Path(tmp) / "expected_checks.parquet"
        as_of = datetime.now(UTC).date()
        tally = bundle.expected_checks(
            load_contracts(load_reference()),
            staged_file,
            history_file,
            accepted_file,
            out,
            as_of,
        )
        lake.upload(out, bundle.EXPECTED_CHECKS_PATH)
        print(f"expected gate on {as_of}: {tally}")

    todo = plan_upload(data_dir / "raw", "Files/raw", lake.list_files("Files/raw"))
    total = sum(local.stat().st_size for local, _ in todo)
    print(f"raw files to send: {len(todo):,} ({total / 1e6:,.1f} MB)")
    for n, (local, remote) in enumerate(todo, 1):
        lake.upload(local, remote)
        if n % 50 == 0 or n == len(todo):
            print(f"  {n:,}/{len(todo):,}", flush=True)
    return 0


def cmd_render(args: argparse.Namespace) -> int:
    PIPELINE_FILE.write_text(render(), encoding="utf-8", newline="\n")
    print(f"wrote {PIPELINE_FILE}")
    return 0


def cmd_deploy(args: argparse.Namespace) -> int:
    if PIPELINE_FILE.read_text(encoding="utf-8") != render():
        raise SystemExit("pipeline-content.json is stale: run `merx-fabric render`")
    client = FabricClient()
    _require_active(client)
    for name, item_id in deploy(client, _workspace(client), _sources()).items():
        print(f"  {name}: {item_id}")
    return 0


def cmd_run(args: argparse.Namespace) -> int:
    client = FabricClient()
    _require_active(client)
    workspace = _workspace(client)
    item = next((i for i in client.items(workspace) if i.display_name == args.item), None)
    if item is None or item.type not in {"Notebook", "DataPipeline"}:
        raise SystemExit(f"no notebook or pipeline named {args.item!r}")
    job_type = "RunNotebook" if item.type == "Notebook" else "Pipeline"
    print(f"running {item.display_name} ...", flush=True)
    job = client.run_job(workspace, item.id, job_type, raise_on_failure=False)
    if job_type == "Pipeline":
        for run in client.pipeline_activity_runs(workspace, job["id"]):
            error = (run.get("error") or {}).get("message") or ""
            print(
                f"  {run.get('activityName', '?'):32} {run.get('status', '?'):10} "
                f"{(run.get('durationInMs') or 0) / 1000:7.1f}s {error[:200]}"
            )
    print(
        f"{item.display_name}: {job['status']}"
        + (f" ({job.get('failureReason')})" if job["status"] != "Completed" else "")
    )
    return 0 if job["status"] == "Completed" else 1


def cmd_parity(args: argparse.Namespace) -> int:
    client = FabricClient()
    _require_active(client)
    lake = _lake(client, _workspace(client))
    failed = 0
    for title, path in (
        ("silver.staged", "Files/meta/parity.json"),
        ("silver.pit", "Files/meta/pit_parity.json"),
        ("checks and gate", "Files/meta/checks_parity.json"),
    ):
        if path not in lake.list_files(path.rsplit("/", 1)[0]):
            print(f"{title}: no parity result yet ({path})")
            continue
        print(f"{title}:")
        failed += _print_parity(json.loads(lake.read(path)))
    return 1 if failed else 0


def _print_parity(result: list[dict]) -> int:
    for row in result:
        print(
            f"  {row['dataset_id']:36} {row['status']:8} fabric={row['fabric_rows']:>9,} "
            f"expected={row['expected_rows']:>9,} only_fabric={row['only_fabric']:,} "
            f"only_expected={row['only_expected']:,}"
        )
    tally = {s: sum(r["status"] == s for r in result) for s in ("match", "newer", "mismatch")}
    print(
        f"{tally['match']}/{len(result)} datasets match; {tally['newer']} newer; "
        f"{tally['mismatch']} mismatched"
    )
    return tally["mismatch"]


def main(argv: list[str] | None = None) -> int:
    load_dotenv()
    parser = argparse.ArgumentParser(prog="merx-fabric", description=__doc__.splitlines()[0])
    commands = parser.add_subparsers(dest="command", required=True)
    login = commands.add_parser("login", help="sign in in the browser")
    login.add_argument("--device-code", action="store_true")
    login.set_defaults(func=cmd_login)
    commands.add_parser("status", help="capacity, workspace and items").set_defaults(
        func=cmd_status
    )
    commands.add_parser("setup", help="workspace, lakehouse, connections").set_defaults(
        func=cmd_setup
    )
    commands.add_parser("upload-code", help="merx's code and configuration").set_defaults(
        func=cmd_upload_code
    )
    raw = commands.add_parser("upload-raw", help="a data directory's raw zone and records")
    raw.add_argument("data_dir")
    raw.set_defaults(func=cmd_upload_raw)
    commands.add_parser("render", help="regenerate the pipeline definition").set_defaults(
        func=cmd_render
    )
    commands.add_parser("deploy", help="create or update every item").set_defaults(func=cmd_deploy)
    run = commands.add_parser("run", help="run a notebook or the pipeline and wait")
    run.add_argument("item")
    run.set_defaults(func=cmd_run)
    commands.add_parser("parity", help="silver tables against the main system").set_defaults(
        func=cmd_parity
    )
    args = parser.parse_args(argv)
    try:
        return args.func(args)
    except FabricError as error:
        print(f"error: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
