"""The Fabric port's plumbing, tested without Fabric: nothing here touches the network."""

from __future__ import annotations

import ast
import base64
import io
import json
import subprocess
import sys
import zipfile
from datetime import date, datetime
from pathlib import Path

import duckdb
import pytest
from merx_fabric import bundle, pipeline
from merx_fabric.deploy import (
    WORKSPACE_DIR,
    UnresolvedReferenceError,
    item_folders,
    references,
    resolve_references,
)
from merx_fabric.onelake import plan_upload
from merx_fabric.sources import (
    WHOLE_FILE_FORMATS,
    as_parameter_default,
    connection_name,
    copy_sources,
    fetched_by,
)

from merx.config import REPO_ROOT
from merx.contracts import load_contracts
from merx.reference import load_reference


@pytest.fixture(scope="module")
def contracts():
    return load_contracts(load_reference())


# ------------------------------------------------------------------ sources


def test_every_whole_file_contract_is_fetched_once(contracts):
    sources = copy_sources(contracts)
    fetched = [entry["dataset"] for entries in sources.values() for entry in entries]
    expected = sorted(c.id for c in contracts if c.source.format in WHOLE_FILE_FORMATS)
    assert sorted(fetched) == expected
    assert len(fetched) == len(set(fetched))


def test_every_contract_has_a_route_into_fabric(contracts):
    """A new format must be given a route, not dropped: `fetched_by` raises for one."""
    routes = {c.id: fetched_by(c) for c in contracts}
    tally = {r: sum(v == r for v in routes.values()) for r in ("copy", "notebook")}
    assert tally == {"copy": 31, "notebook": 5}


def test_the_fetch_notebook_lands_files_bronze_accepts():
    source = _notebook("nb_fetch_api")
    assert 'Z__fabric.bin"' in source
    assert 'f"raw/{source.provider}/{contract.id}" + (f"/{partition}" if partition else "")' in (
        source
    )
    assert "CHUNKED_FETCH" in source


def test_the_fetch_notebook_reads_keys_from_the_vault_only(contracts):
    """The key comes from the vault, never from the environment or a literal, and every
    format that needs one is fetched with it."""
    source = _notebook("nb_fetch_api")
    assert "notebookutils.credentials.getSecret(vault" in source
    assert "os.environ" not in source
    assert "scrub(" in source
    needs_key = {c.source.format for c in contracts if c.source.api_key_env}
    assert needs_key == {"eia_api_v2"}
    assert 'API_KEY_FORMATS = {"eia_api_v2"}' in source


def test_settings_name_the_vault_and_secrets_but_hold_no_value(contracts):
    settings = bundle.settings(contracts, "kv-example")
    assert settings == {
        "key_vault_url": "https://kv-example.vault.azure.net/",
        "secrets": {"EIA_API_KEY": "eia-api-key"},
    }
    assert bundle.settings(contracts, None)["key_vault_url"] is None


def test_every_fetched_host_has_a_pipeline_loop(contracts):
    assert set(copy_sources(contracts)) == set(pipeline.HOSTS.values())


def test_entries_use_the_raw_zone_layout(contracts):
    by_id = {c.id: c for c in contracts}
    for entries in copy_sources(contracts).values():
        for entry in entries:
            contract = by_id[entry["dataset"]]
            folder = f"raw/{contract.source.provider}/{contract.id}"
            yearly = contract.source.partitions is not None
            assert entry["folder"] == (folder + "/{year}" if yearly else folder)
            assert ("{year}" in entry["relative_url"]) == yearly
            assert entry["relative_url"].startswith("/")
            assert entry["suffix"].startswith(".")


def test_parameter_default_survives_being_inside_a_json_string(contracts):
    entries = copy_sources(contracts)["www.eia.gov"]
    document = '{"defaultValue": "' + as_parameter_default(entries) + '"}'
    assert json.loads(json.loads(document)["defaultValue"]) == entries


# ----------------------------------------------------------------- pipeline


def test_pipeline_file_is_in_step_with_its_generator():
    path = WORKSPACE_DIR / "pl_merx_ingest.DataPipeline" / "pipeline-content.json"
    assert path.read_text(encoding="utf-8") == pipeline.render(), "run `merx-fabric render`"


def test_pipeline_references_are_ones_the_deployer_resolves():
    refs = references(pipeline.render())
    kinds = {ref.partition(":")[0] for ref in refs}
    assert kinds <= {"workspace.id", "Lakehouse", "Notebook", "Connection", "Sources"}
    notebooks = {f.display_name for f in item_folders() if f.type == "Notebook"}
    assert {r.removeprefix("Notebook:") for r in refs if r.startswith("Notebook:")} <= notebooks
    hosts = set(pipeline.HOSTS.values())
    assert {r.removeprefix("Sources:") for r in refs if r.startswith("Sources:")} == hosts
    connections = {connection_name(h) for h in hosts}
    assert {r.removeprefix("Connection:") for r in refs if r.startswith("Connection:")} == (
        connections
    )


def test_each_loop_reads_its_own_parameter():
    properties = pipeline.definition()["properties"]
    loops = [a for a in properties["activities"] if a["type"] == "ForEach"]
    assert len(loops) == len(pipeline.HOSTS)
    for loop in loops:
        name = loop["name"].removeprefix("fetch_")
        assert f"parameters.{name}_files" in loop["typeProperties"]["items"]["value"]
        assert f"{name}_files" in properties["parameters"]


def test_bronze_waits_for_every_loop_even_a_failed_one():
    activities = {a["name"]: a for a in pipeline.definition()["properties"]["activities"]}
    waits = activities["nb_bronze"]["dependsOn"]
    assert {d["activity"] for d in waits} == {f"fetch_{n}" for n in pipeline.HOSTS} | {
        pipeline.FETCH_NOTEBOOK
    }
    assert all(d["dependencyConditions"] == ["Completed"] for d in waits)
    assert activities["nb_staged"]["dependsOn"][0]["activity"] == "nb_bronze"
    assert activities["nb_pit"]["dependsOn"][0]["activity"] == "nb_bronze"
    assert {d["activity"] for d in activities["nb_checks"]["dependsOn"]} == {"nb_staged", "nb_pit"}


def test_a_failed_fetch_fails_the_run_even_though_bronze_runs():
    """Bronze runs on Completed, which handles a fetch's failure; without a Fail activity
    on each fetch's Failed path the run ended Succeeded with nothing fetched (2026-12-19)."""
    activities = pipeline.definition()["properties"]["activities"]
    fetches = [a["name"] for a in activities if a["type"] == "ForEach"] + [pipeline.FETCH_NOTEBOOK]
    fails = {a["name"]: a for a in activities if a["type"] == "Fail"}
    assert set(fails) == {f"fail_{name}" for name in fetches}
    for name in fetches:
        assert fails[f"fail_{name}"]["dependsOn"] == [
            {"activity": name, "dependencyConditions": ["Failed"]}
        ]
    depended_on = {d["activity"] for a in activities for d in a["dependsOn"]}
    assert not depended_on & set(fails), "a Fail activity must be a last activity"


def test_fetch_notebook_selection_runs_against_the_real_registry(contracts):
    """The notebook's selection line, evaluated with merx's own objects: it once combined
    a dict with a set, which only failed on Fabric."""
    from merx.sources.partitions import CHUNKED_FETCH

    source = _notebook("nb_fetch_api")
    lines = [ln for ln in source.splitlines() if ln.startswith(("API_KEY_FORMATS =", "FORMATS ="))]
    scope = {"CHUNKED_FETCH": CHUNKED_FETCH}
    for line in lines:
        exec(line, scope)
    assert len(lines) == 2
    assert sorted(c.id for c in contracts if c.source.format in scope["FORMATS"]) == sorted(
        c.id for c in contracts if fetched_by(c) == "notebook"
    )


def test_landed_file_names_match_what_bronze_accepts():
    """The pipeline's file name expression and bronze's pattern must agree."""
    source = _notebook("nb_bronze")
    assert "Z__(fabric|[0-9a-f]{12})" in source
    assert "'Z__fabric', item().suffix" in pipeline.render()


# ------------------------------------------------------------------ deploy


def test_references_resolve_or_stop_the_deploy():
    text = '{"a": "{{Notebook:nb_bronze}}", "b": "{{workspace.id}}"}'
    resolved = resolve_references(text, {"Notebook:nb_bronze": "n1", "workspace.id": "w1"}.get)
    assert resolved == '{"a": "n1", "b": "w1"}'
    with pytest.raises(UnresolvedReferenceError, match="Notebook:nb_bronze"):
        resolve_references(text, {"workspace.id": "w1"}.get)


def test_item_folders_match_their_platform_files():
    folders = {(f.display_name, f.type) for f in item_folders()}
    assert folders == {
        ("lh_merx", "Lakehouse"),
        ("nb_bronze", "Notebook"),
        ("nb_staged", "Notebook"),
        ("nb_fetch_api", "Notebook"),
        ("nb_pit", "Notebook"),
        ("nb_checks", "Notebook"),
        ("env_merx", "Environment"),
        ("pl_merx_ingest", "DataPipeline"),
    }


# --------------------------------------------------------------- notebooks


def _notebook(name: str) -> str:
    return (WORKSPACE_DIR / f"{name}.Notebook" / "notebook-content.py").read_text(encoding="utf-8")


@pytest.mark.parametrize("name", ["nb_bronze", "nb_staged", "nb_fetch_api", "nb_pit", "nb_checks"])
def test_notebooks_are_python_in_fabric_format(name):
    source = _notebook(name)
    assert source.startswith("# Fabric notebook source")
    ast.parse(source)


def test_bronze_reads_the_status_column_where_the_schema_puts_it():
    """`parse` returns tuples; the filter on status indexes into them by position."""
    tree = ast.parse(_notebook("nb_bronze"))
    schema = next(
        node.value
        for node in tree.body
        if isinstance(node, ast.Assign) and getattr(node.targets[0], "id", "") == "FILE_SCHEMA"
    )
    names = [field.args[0].value for field in schema.args[0].elts]
    assert f'r[0][{names.index("status")}] == "ok"' in _notebook("nb_bronze")


# ------------------------------------------------------------------ bundle


def test_code_zip_holds_the_package_and_is_reproducible():
    first, second = bundle.code_zip(), bundle.code_zip()
    assert first == second
    names = zipfile.ZipFile(io.BytesIO(first)).namelist()
    assert "merx/engine/formats.py" in names
    assert "merx/engine/knowledge.py" in names
    assert all(name.startswith("merx/") and name.endswith(".py") for name in names)


def test_what_spark_imports_needs_no_duckdb():
    """The Spark runtime has no DuckDB or Dagster: the readers, the knowledge-time rule
    and the fetch code must import without them (D-034, D-038)."""
    code = (
        "import sys\n"
        "for m in ('duckdb', 'pyarrow', 'dagster'): sys.modules[m] = None\n"
        "import merx.engine.formats, merx.engine.knowledge, merx.contracts\n"
        "import merx.sources.partitions, merx.sources.http\n"
    )
    result = subprocess.run(
        [sys.executable, "-c", code], cwd=REPO_ROOT, capture_output=True, text=True
    )
    assert result.returncode == 0, result.stderr


def _database(tmp_path: Path) -> Path:
    path = tmp_path / "merx.duckdb"
    con = duckdb.connect(str(path))
    con.execute("CREATE SCHEMA meta; CREATE SCHEMA staged")
    con.execute(
        "CREATE TABLE meta.raw_manifest (path VARCHAR, dataset_id VARCHAR, provider VARCHAR, "
        "url VARCHAR, fetched_at_utc TIMESTAMP, sha256 VARCHAR, bytes BIGINT, "
        "partition VARCHAR, origin VARCHAR, archive_url VARCHAR)"
    )
    con.execute(
        "INSERT INTO meta.raw_manifest VALUES "
        "('raw/eia/a/2.xls', 'a', 'eia', 'u', '2026-10-02 00:00:00', 's', 1, NULL, 'direct', NULL),"
        "('raw/eia/a/1.xls', 'a', 'eia', 'u', '2014-01-01 12:00:00', 's', 1, NULL, 'archive', 'w')"
    )
    con.execute(
        'CREATE TABLE staged."a" (measure VARCHAR, valid_date DATE, period INTEGER, value DOUBLE)'
    )
    con.execute(
        'INSERT INTO staged."a" VALUES '
        "('price', '2026-01-02', 0, 1.5), ('price', '2026-01-05', 0, NULL)"
    )
    con.close()
    return path


def test_manifest_lines_are_oldest_first_with_iso_times(tmp_path):
    lines = bundle.manifest_lines(_database(tmp_path)).decode().splitlines()
    records = [json.loads(line) for line in lines]
    assert [r["origin"] for r in records] == ["archive", "direct"]
    assert datetime.fromisoformat(records[0]["fetched_at_utc"]) == datetime(2014, 1, 1, 12)


def test_expected_staged_keeps_every_row_including_nulls(tmp_path):
    out = tmp_path / "expected.parquet"
    assert bundle.expected_staged(_database(tmp_path), out) == 2
    rows = duckdb.sql(f"SELECT * FROM '{out.as_posix()}' ORDER BY valid_date").fetchall()
    assert rows == [
        ("a", "price", date(2026, 1, 2), 0, 1.5),
        ("a", "price", date(2026, 1, 5), 0, None),
    ]


# ----------------------------------------------------------------- onelake


def test_upload_plan_sends_only_missing_or_changed_files(tmp_path):
    (tmp_path / "eia" / "a").mkdir(parents=True)
    (tmp_path / "eia" / "a" / "same.xls").write_bytes(b"12345")
    (tmp_path / "eia" / "a" / "new.xls").write_bytes(b"1")
    (tmp_path / "eia" / "a" / "short.xls").write_bytes(b"123")
    remote = {"Files/raw/eia/a/same.xls": 5, "Files/raw/eia/a/short.xls": 2}
    planned = [remote_path for _, remote_path in plan_upload(tmp_path, "Files/raw", remote)]
    assert planned == ["Files/raw/eia/a/new.xls", "Files/raw/eia/a/short.xls"]


def test_package_imports_on_the_spark_runtimes_python():
    """The Spark runtime runs Python 3.13, the main system 3.14. 3.14 evaluates
    annotations lazily, so an annotation may name a class not yet defined; 3.13 evaluates
    it on the spot and fails to import (found live: `-> Source` inside `Source`). Every
    module must parse as 3.13 and name no class before it exists."""
    package = REPO_ROOT / "src" / "merx"
    problems = []
    for path in sorted(package.rglob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"), feature_version=(3, 13))
        if any(isinstance(n, ast.ImportFrom) and n.module == "__future__" for n in tree.body):
            continue
        defined_at = {n.name: i for i, n in enumerate(tree.body) if isinstance(n, ast.ClassDef)}
        for i, node in enumerate(tree.body):
            if not isinstance(node, ast.ClassDef | ast.FunctionDef):
                continue
            for sub in ast.walk(node):
                annotations = []
                if isinstance(sub, ast.FunctionDef | ast.AsyncFunctionDef):
                    arguments = sub.args.posonlyargs + sub.args.args + sub.args.kwonlyargs
                    annotations = [a.annotation for a in arguments if a.annotation]
                    annotations += [sub.returns] if sub.returns else []
                elif isinstance(sub, ast.AnnAssign):
                    annotations = [sub.annotation]
                for annotation in annotations:
                    for name in ast.walk(annotation):
                        if isinstance(name, ast.Name) and defined_at.get(name.id, -1) >= i:
                            problems.append(f"{path.name}:{sub.lineno} names {name.id}")
    assert problems == []


def test_expected_pit_is_merx_own_replay_with_unreadable_files_left_out(tmp_path, contracts):
    """The parity answer for silver.pit is computed by `merx.engine.pit.replay` from the
    raw files, so a torn file is left out exactly as the main system now leaves it out."""
    import pyarrow.parquet as pq

    from merx.store.raw import RawZone

    api = next(c for c in contracts if c.id == "eia_api_wti_spot")

    def page(rows, total):
        data = [{"period": d, "series": "RWTC", "value": v, "units": "$/BBL"} for d, v in rows]
        return {"response": {"total": str(total), "dateFormat": "YYYY-MM-DD", "data": data}}

    zone = RawZone(tmp_path)
    for day, pages in (
        (3, [page([("2026-11-02", "60")], 1)]),
        (4, [page([("2026-11-02", "60")], 1), page([("2026-11-03", "61")], 2)]),  # torn
        (5, [page([("2026-11-02", "60.5"), ("2026-11-03", "61")], 2)]),
    ):
        zone.land(
            dataset_id=api.id,
            provider="eia",
            url=api.source.url,
            content=json.dumps({"pages": pages}).encode(),
            http_status=200,
            headers={},
            fetched_at_utc=datetime(2026, 11, day, 12),
        )
    out = tmp_path / "pit.parquet"
    rows, unreadable = bundle.expected_pit(tmp_path, [api], out)
    table = pq.read_table(out).to_pylist()
    assert (rows, unreadable) == (3, 1)
    assert [(r["valid_date"].isoformat(), r["value"], r["ended_by"]) for r in table] == [
        ("2026-11-02", 60.0, "revised"),
        ("2026-11-02", 60.5, None),
        ("2026-11-03", 61.0, None),
    ]
    assert set(table[0]) == {"dataset_id", *bundle.PIT_COLUMNS}


# ------------------------------------------------------------ checks and gate


def test_the_environment_pins_the_duckdb_merx_runs():
    # Compare the two pins, not the installed version: without an exact pin an install
    # picks up whatever is newest, and the two runtimes drift apart.
    import tomllib

    project = tomllib.loads((REPO_ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    pins = [d for d in project["project"]["dependencies"] if d.startswith("duckdb")]
    assert len(pins) == 1 and pins[0].startswith("duckdb=="), pins
    folder = WORKSPACE_DIR / "env_merx.Environment"
    libraries = (folder / "Libraries" / "PublicLibraries" / "environment.yml").read_text()
    assert pins[0] in libraries


def test_the_checks_notebook_runs_in_the_environment():
    source = _notebook("nb_checks")
    assert '"environmentId": "{{Environment:env_merx}}"' in source
    assert "from merx.engine.assess import" in source


def test_an_environment_is_published_only_when_its_files_change():
    from merx_fabric.deploy import environment_changed

    folder = next(f for f in item_folders() if f.type == "Environment")
    parts = folder.parts()
    current = {p["path"]: base64.b64decode(p["payload"]) for p in parts}
    current[".platform"] = b"rewritten by the workspace"
    assert not environment_changed(parts, current)
    current["Libraries/PublicLibraries/environment.yml"] = b"dependencies: []"
    assert environment_changed(parts, current)


def _checks_fixture(tmp_path):
    """A tier-1 dataset that lost a value its history knew, and a tier-3 one with a
    value out of range: blocked and warn."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    staged = pa.table(
        {
            "dataset_id": ["eia_wti_spot", "worldbank_gold_price"],
            "measure": ["price", "price"],
            "valid_date": pa.array([date(2026, 12, 17), date(2026, 11, 1)], pa.date32()),
            "period": pa.array([0, 0], pa.int32()),
            "value": [70.0, 99999.0],
        }
    )
    history = pa.table(
        {
            "dataset_id": ["eia_wti_spot", "eia_wti_spot"],
            "measure": ["price", "price"],
            "valid_date": pa.array([date(2026, 12, 16), date(2026, 12, 17)], pa.date32()),
            "period": pa.array([0, 0], pa.int32()),
            "valid_time_utc": pa.array([None, None], pa.timestamp("us")),
            "value": [69.0, 70.0],
            "known_from_utc": pa.array([datetime(2026, 12, 17), datetime(2026, 12, 18)]),
            "known_to_utc": pa.array([datetime(2026, 12, 18), None], pa.timestamp("us")),
        }
    )
    paths = {name: tmp_path / f"{name}.parquet" for name in ("staged", "history")}
    pq.write_table(staged, paths["staged"])
    pq.write_table(history, paths["history"])
    db = tmp_path / "box.duckdb"
    duckdb.connect(str(db)).close()
    paths["accepted"] = tmp_path / "accepted.parquet"
    assert bundle.accepted_withdrawals(db, paths["accepted"]) == 0
    return paths


def test_expected_checks_reproduce_the_gate(tmp_path, contracts):
    paths = _checks_fixture(tmp_path)
    chosen = [c for c in contracts if c.id in {"eia_wti_spot", "worldbank_gold_price"}]
    out = tmp_path / "checks.parquet"
    tally = bundle.expected_checks(
        chosen, paths["staged"], paths["history"], paths["accepted"], out, date(2026, 12, 18)
    )
    assert tally == {"blocked": 1, "warn": 1}
    import pyarrow.parquet as pq

    rows = {(r["dataset_id"], r["check_name"]): r for r in pq.read_table(out).to_pylist()}
    withdrawn = rows[("eia_wti_spot", "no_withdrawals")]
    assert (withdrawn["passed"], withdrawn["gate_status"]) == (False, "blocked")
    assert withdrawn["description"] == "1 previously known values missing from this build"
    assert rows[("worldbank_gold_price", "range_value")]["passed"] is False
    assert {r["as_of"] for r in rows.values()} == {date(2026, 12, 18)}
