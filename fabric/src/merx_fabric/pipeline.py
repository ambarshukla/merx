"""The ingest pipeline's definition, generated rather than hand-written.

Three hosts, three loops that differ only in their connection and their list of files, a
notebook that fetches the date-range APIs and the EIA API (D-038, D-040), then bronze,
and after it staging and the point-in-time history side by side (D-039), then the checks
and the publish gate (D-042). Writing that out by hand would be three copies of one Copy
activity drifting apart, so the JSON is built here and written to
`fabric/workspace/pl_merx_ingest.DataPipeline/pipeline-content.json`, where a test keeps
the file and this function in step. Ids are still `{{...}}` references, resolved per
workspace at deploy time (D-035).

Each file lands as `<folder>/<fetched_at>Z__fabric<suffix>`, the raw zone's naming
with `fabric` where the main system puts a checksum prefix (bronze computes the real
checksum), and with the fetch time taken when the copy runs.
"""

from __future__ import annotations

import json

from merx_fabric.sources import connection_name

USER_AGENT = "merx/0.1 (+https://github.com/ambarshukla/merx)"

#: Loop name -> host. The order is the order activities appear in the file.
HOSTS = {"eia": "www.eia.gov", "cftc": "www.cftc.gov", "worldbank": "thedocs.worldbank.org"}

#: The notebook that fetches the sources a Copy activity cannot.
FETCH_NOTEBOOK = "nb_fetch_api"

_POLICY = {
    "timeout": "0.00:10:00",
    "retry": 2,
    "retryIntervalInSeconds": 60,
    "secureOutput": False,
    "secureInput": False,
}


def _expression(value: str) -> dict[str, str]:
    return {"value": value, "type": "Expression"}


def _copy(host: str) -> dict:
    return {
        "name": f"copy_{host.replace('.', '_')}",
        "type": "Copy",
        "dependsOn": [],
        "policy": _POLICY,
        "typeProperties": {
            "source": {
                "type": "BinarySource",
                "storeSettings": {
                    "type": "HttpReadSettings",
                    "requestMethod": "GET",
                    "additionalHeaders": f"User-Agent: {USER_AGENT}",
                },
                "formatSettings": {"type": "BinaryReadSettings"},
                "datasetSettings": {
                    "annotations": [],
                    "type": "Binary",
                    "typeProperties": {
                        "location": {
                            "type": "HttpServerLocation",
                            "relativeUrl": _expression(
                                "@replace(item().relative_url, '{year}', "
                                "formatDateTime(pipeline().TriggerTime, 'yyyy'))"
                            ),
                        }
                    },
                    "externalReferences": {
                        "connection": f"{{{{Connection:{connection_name(host)}}}}}"
                    },
                },
            },
            "sink": {
                "type": "BinarySink",
                "storeSettings": {"type": "LakehouseWriteSettings"},
                "datasetSettings": {
                    "annotations": [],
                    "linkedService": {
                        "name": "lh_merx",
                        "properties": {
                            "annotations": [],
                            "type": "Lakehouse",
                            "typeProperties": {
                                "workspaceId": "{{workspace.id}}",
                                "artifactId": "{{Lakehouse:lh_merx}}",
                                "rootFolder": "Files",
                            },
                        },
                    },
                    "type": "Binary",
                    "typeProperties": {
                        "location": {
                            "type": "LakehouseLocation",
                            "folderPath": _expression(
                                "@replace(item().folder, '{year}', "
                                "formatDateTime(pipeline().TriggerTime, 'yyyy'))"
                            ),
                            "fileName": _expression(
                                "@concat(formatDateTime(utcNow(), 'yyyyMMddTHHmmssffffff'), "
                                "'Z__fabric', item().suffix)"
                            ),
                        }
                    },
                },
            },
            "enableStaging": False,
        },
    }


def _loop(name: str, host: str) -> dict:
    return {
        "name": f"fetch_{name}",
        "type": "ForEach",
        "dependsOn": [],
        "typeProperties": {
            "items": _expression(f"@json(pipeline().parameters.{name}_files)"),
            "isSequential": False,
            "batchCount": 4,
            "activities": [_copy(host)],
        },
    }


def _notebook(name: str, after: list[str], condition: str) -> dict:
    return {
        "name": name,
        "type": "TridentNotebook",
        "dependsOn": [{"activity": a, "dependencyConditions": [condition]} for a in after],
        "policy": {**_POLICY, "timeout": "0.02:00:00", "retry": 0},
        "typeProperties": {
            "notebookId": f"{{{{Notebook:{name}}}}}",
            "workspaceId": "{{workspace.id}}",
        },
    }


def _fail_if_failed(name: str) -> dict:
    """A Fail activity that runs only when `name` failed.

    Bronze waits on `Completed`, so a fetch that fails is a handled failure as far as the
    pipeline is concerned, and the run would end `Succeeded` (seen live 2026-12-19). A run
    fails only when one of its last activities fails; this is one, so it carries the
    failure through to the run's status while bronze still parses what did land."""
    return {
        "name": f"fail_{name}",
        "type": "Fail",
        "dependsOn": [{"activity": name, "dependencyConditions": ["Failed"]}],
        "typeProperties": {
            "message": f"{name} failed; bronze ran on what did land. See {name}'s error.",
            "errorCode": "FetchFailed",
        },
    }


def definition() -> dict:
    loops = [_loop(name, host) for name, host in HOSTS.items()]
    fetches = [loop["name"] for loop in loops] + [FETCH_NOTEBOOK]
    return {
        "properties": {
            "description": (
                "Fetch every whole-file source into Files/raw (one loop per host, the "
                "file lists generated from the contracts) and the date-range APIs "
                "and the EIA API (nb_fetch_api), then parse new raw files into bronze and "
                "rebuild silver.staged and silver.pit, then run every contract's checks and the "
                "publish gate into gold. Bronze runs once every fetch has "
                "finished, even if one failed, so one unreachable host does not hold "
                "back the others; a fail_ activity per fetch still fails the run."
            ),
            "activities": [
                *loops,
                _notebook(FETCH_NOTEBOOK, [], "Succeeded"),
                # Completed, not Succeeded: parse whatever did land.
                _notebook("nb_bronze", fetches, "Completed"),
                _notebook("nb_staged", ["nb_bronze"], "Succeeded"),
                _notebook("nb_pit", ["nb_bronze"], "Succeeded"),
                # The checks read both silver tables: no_withdrawals compares with history.
                _notebook("nb_checks", ["nb_staged", "nb_pit"], "Succeeded"),
                *(_fail_if_failed(name) for name in fetches),
            ],
            "parameters": {
                f"{name}_files": {"type": "string", "defaultValue": f"{{{{Sources:{host}}}}}"}
                for name, host in HOSTS.items()
            },
        }
    }


def render() -> str:
    return json.dumps(definition(), indent=2) + "\n"
