"""A small client for the Fabric REST API (https://api.fabric.microsoft.com/v1).

Only what this project uses: workspaces, items and their definitions,
connections, and job instances (running a notebook or a pipeline). Two Fabric
conventions shape the code:

- **Long-running operations.** Creating an item with a definition, or
  updating one, may answer `202 Accepted` with an `x-ms-operation-id`. The
  operation is polled at `/operations/{id}` until it succeeds or fails, and the
  created resource, if any, is read from `/operations/{id}/result`.
- **Job instances.** Running a notebook answers `202` with a `Location` header
  pointing at the job instance; that URL is polled until the job reaches a
  terminal status. A notebook failure surfaces as `status == "Failed"` with a
  `failureReason`, not as an HTTP error, so it is raised explicitly here.

Throttling (`429`) honours `Retry-After`. Everything is synchronous: the
calls are few, and a script that blocks until Fabric finishes is easier to
reason about than one that returns early.
"""

from __future__ import annotations

import base64
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

import requests

from merx_fabric import auth

BASE_URL = "https://api.fabric.microsoft.com/v1"
TERMINAL_JOB_STATES = {"Completed", "Failed", "Cancelled", "Deduped"}


class FabricError(RuntimeError):
    """A Fabric call or operation that did not succeed."""


@dataclass(frozen=True)
class Item:
    id: str
    display_name: str
    type: str


class FabricClient:
    def __init__(
        self,
        token_provider: Callable[[], str] = auth.token,
        session: requests.Session | None = None,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self._token = token_provider
        self._session = session or requests.Session()
        self._sleep = sleep

    # ------------------------------------------------------------------ HTTP

    def _request(self, method: str, path_or_url: str, **kwargs: Any) -> requests.Response:
        url = path_or_url if path_or_url.startswith("https://") else BASE_URL + path_or_url
        for _attempt in range(8):
            response = self._session.request(
                method,
                url,
                headers={"Authorization": f"Bearer {self._token()}"},
                timeout=60,
                **kwargs,
            )
            if response.status_code != 429:
                break
            self._sleep(float(response.headers.get("Retry-After", "10")))
        if response.status_code >= 400:
            raise FabricError(f"{method} {url} -> {response.status_code}: {response.text[:500]}")
        return response

    def get(self, path: str) -> Any:
        return self._request("GET", path).json()

    def _paged(self, path: str) -> list[dict[str, Any]]:
        values: list[dict[str, Any]] = []
        url: str | None = path
        while url:
            body = self._request("GET", url).json()
            values.extend(body.get("value", []))
            url = body.get("continuationUri")
        return values

    def _post_lro(self, path: str, body: dict[str, Any] | None = None) -> dict[str, Any] | None:
        """POST and, if the call went asynchronous, wait for its result."""
        response = self._request("POST", path, json=body)
        if response.status_code != 202:
            return response.json() if response.content else None
        operation_id = response.headers.get("x-ms-operation-id")
        if not operation_id:
            return None
        while True:
            self._sleep(float(response.headers.get("Retry-After", "3")))
            response = self._request("GET", f"/operations/{operation_id}")
            state = response.json()
            status = state.get("status")
            if status == "Succeeded":
                break
            if status in {"Failed", "Undefined"}:
                raise FabricError(f"operation {operation_id} {status}: {state.get('error')}")
        try:
            return self._request("GET", f"/operations/{operation_id}/result").json()
        except FabricError:
            # Operations with no resource to return (updateDefinition) have no
            # result endpoint; success is all there is to report.
            return None

    # ------------------------------------------------------------- resources

    def capacity_id(self, display_name: str) -> str:
        for capacity in self._paged("/capacities"):
            if capacity["displayName"] == display_name:
                return capacity["id"]
        raise FabricError(f"no capacity named {display_name!r} visible to this user")

    def capacity_state(self, display_name: str) -> str:
        for capacity in self._paged("/capacities"):
            if capacity["displayName"] == display_name:
                return capacity["state"]
        raise FabricError(f"no capacity named {display_name!r} visible to this user")

    def find_workspace(self, display_name: str) -> str | None:
        for workspace in self._paged("/workspaces"):
            if workspace["displayName"] == display_name:
                return workspace["id"]
        return None

    def ensure_workspace(self, display_name: str, capacity_name: str) -> str:
        """The workspace's id, creating it on the capacity if it is missing."""
        existing = self.find_workspace(display_name)
        if existing:
            return existing
        created = self._post_lro(
            "/workspaces",
            {"displayName": display_name, "capacityId": self.capacity_id(capacity_name)},
        )
        assert created is not None
        return created["id"]

    def connections(self) -> list[dict[str, Any]]:
        return self._paged("/connections")

    def upsert_cloud_connection(
        self,
        display_name: str,
        connection_type: str,
        parameters: dict[str, str],
        encryption: str = "NotEncrypted",
        credential_type: str = "Anonymous",
        creation_method: str | None = None,
    ) -> str:
        """A shareable cloud connection; every source here is public, so anonymous.

        Connections belong to the tenant, not a workspace, and are found by
        display name. An existing one is left as it is when its target matches,
        and refused otherwise: repointing a shared connection silently would
        move every item that uses it.
        """
        for connection in self.connections():
            if connection["displayName"] != display_name:
                continue
            path = connection["connectionDetails"].get("path", "")
            if not all(value.lower() in path.lower() for value in parameters.values()):
                raise FabricError(f"connection {display_name!r} exists but points at {path!r}")
            return connection["id"]
        body = {
            "connectivityType": "ShareableCloud",
            "displayName": display_name,
            "connectionDetails": {
                "type": connection_type,
                "creationMethod": creation_method or connection_type,
                "parameters": [
                    {"dataType": "Text", "name": name, "value": value}
                    for name, value in parameters.items()
                ],
            },
            "privacyLevel": "Organizational",
            "credentialDetails": {
                "singleSignOnType": "None",
                "connectionEncryption": encryption,
                "skipTestConnection": False,
                "credentials": {"credentialType": credential_type},
            },
        }
        return self._request("POST", "/connections", json=body).json()["id"]

    def connection_id(self, display_name: str) -> str | None:
        for connection in self.connections():
            if connection["displayName"] == display_name:
                return connection["id"]
        return None

    def items(self, workspace_id: str) -> list[Item]:
        return [
            Item(v["id"], v["displayName"], v["type"])
            for v in self._paged(f"/workspaces/{workspace_id}/items")
        ]

    def find_item(self, workspace_id: str, display_name: str, item_type: str) -> Item | None:
        for item in self.items(workspace_id):
            if item.display_name == display_name and item.type == item_type:
                return item
        return None

    def ensure_lakehouse(self, workspace_id: str, display_name: str) -> str:
        """A schema-enabled lakehouse (bronze/silver as schemas, not prefixes)."""
        existing = self.find_item(workspace_id, display_name, "Lakehouse")
        if existing:
            return existing.id
        created = self._post_lro(
            f"/workspaces/{workspace_id}/lakehouses",
            {"displayName": display_name, "creationPayload": {"enableSchemas": True}},
        )
        assert created is not None
        return created["id"]

    def lakehouse(self, workspace_id: str, lakehouse_id: str) -> dict[str, Any]:
        return self.get(f"/workspaces/{workspace_id}/lakehouses/{lakehouse_id}")

    def refresh_sql_endpoint(self, workspace_id: str, lakehouse_id: str) -> None:
        """Sync the lakehouse's SQL analytics endpoint with OneLake.

        The endpoint discovers Delta tables written by Spark lazily, and was
        seen listing 1 of 12 freshly written silver tables; anything reading
        the lakehouse through SQL straight after a Spark write refreshes first.
        """
        properties = self.lakehouse(workspace_id, lakehouse_id)["properties"]
        endpoint_id = properties["sqlEndpointProperties"]["id"]
        self._post_lro(f"/workspaces/{workspace_id}/sqlEndpoints/{endpoint_id}/refreshMetadata", {})

    def upsert_item(
        self, workspace_id: str, display_name: str, item_type: str, parts: list[dict[str, str]]
    ) -> str:
        """Create the item with this definition, or replace an existing one's."""
        existing = self.find_item(workspace_id, display_name, item_type)
        definition = {"parts": parts}
        if existing:
            self._post_lro(
                f"/workspaces/{workspace_id}/items/{existing.id}/updateDefinition",
                {"definition": definition},
            )
            return existing.id
        created = self._post_lro(
            f"/workspaces/{workspace_id}/items",
            {"displayName": display_name, "type": item_type, "definition": definition},
        )
        if created is None:  # some item types return nothing; look it up
            found = self.find_item(workspace_id, display_name, item_type)
            if not found:
                raise FabricError(f"{item_type} {display_name!r} not found after creation")
            return found.id
        return created["id"]

    def item_definition(self, workspace_id: str, item_id: str) -> dict[str, bytes]:
        """An item's current definition: part path -> bytes."""
        result = self._post_lro(f"/workspaces/{workspace_id}/items/{item_id}/getDefinition")
        parts = (result or {}).get("definition", {}).get("parts", [])
        return {p["path"]: base64.b64decode(p["payload"]) for p in parts}

    def publish_environment(
        self, workspace_id: str, environment_id: str, poll_seconds: float = 20
    ) -> str:
        """Publish an environment's staged libraries and settings; block until done.

        Publishing installs the libraries into a new environment version, which takes
        minutes; sessions started before it finishes keep the previous version."""
        path = f"/workspaces/{workspace_id}/environments/{environment_id}"
        self._request("POST", f"{path}/staging/publish")
        while True:
            self._sleep(poll_seconds)
            state = self.get(path)["properties"]["publishDetails"]["state"]
            if state.lower() not in {"running", "waiting", "inprogress"}:
                break
        if state.lower() != "success":
            raise FabricError(f"environment publish ended {state}")
        return state

    def run_job(
        self,
        workspace_id: str,
        item_id: str,
        job_type: str,
        poll_seconds: float = 15,
        raise_on_failure: bool = True,
    ) -> dict:
        """Run an item's job on demand and block until it reaches a terminal state.

        `job_type` is `RunNotebook` for a notebook, `Pipeline` for a pipeline.
        With `raise_on_failure=False` a failed job is returned rather than
        raised, so the caller can still report what ran (a pipeline's
        activities) before failing.
        """
        response = self._request(
            "POST", f"/workspaces/{workspace_id}/items/{item_id}/jobs/instances?jobType={job_type}"
        )
        location = response.headers["Location"]
        while True:
            self._sleep(poll_seconds)
            job = self._request("GET", location).json()
            if job.get("status") in TERMINAL_JOB_STATES:
                break
        if raise_on_failure and job["status"] != "Completed":
            raise FabricError(f"{job_type} run {job['status']}: {job.get('failureReason')}")
        return job

    def run_notebook(self, workspace_id: str, notebook_id: str, poll_seconds: float = 15) -> dict:
        return self.run_job(workspace_id, notebook_id, "RunNotebook", poll_seconds)

    def pipeline_activity_runs(self, workspace_id: str, job_id: str) -> list[dict[str, Any]]:
        """Each activity of one pipeline run: name, type, status, duration, error.

        The job instance id doubles as the pipeline run id here. The window
        is wide on purpose; the run id is the real filter.
        """
        body = {
            "filters": [],
            "orderBy": [{"orderBy": "ActivityRunStart", "order": "ASC"}],
            "lastUpdatedAfter": "2000-01-01T00:00:00Z",
            "lastUpdatedBefore": "2100-01-01T00:00:00Z",
        }
        response = self._request(
            "POST",
            f"/workspaces/{workspace_id}/datapipelines/pipelineruns/{job_id}/queryactivityruns",
            json=body,
        )
        payload = response.json()
        return payload.get("value", payload) if isinstance(payload, dict) else payload

    def upsert_daily_schedule(
        self,
        workspace_id: str,
        item_id: str,
        job_type: str,
        times: list[str],
        enabled: bool,
        time_zone: str = "GMT Standard Time",
        start: str = "2026-01-01T00:00:00",
        end: str = "2099-12-31T23:59:00",
    ) -> dict[str, Any]:
        """Create the item's one daily schedule, or update it if it exists."""
        body = {
            "enabled": enabled,
            "configuration": {
                "type": "Daily",
                "startDateTime": start,
                "endDateTime": end,
                "localTimeZoneId": time_zone,
                "times": times,
            },
        }
        path = f"/workspaces/{workspace_id}/items/{item_id}/jobs/{job_type}/schedules"
        existing = self.get(path).get("value", [])
        if existing:
            return self._request("PATCH", f"{path}/{existing[0]['id']}", json=body).json()
        return self._request("POST", path, json=body).json()
