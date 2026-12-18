"""Read and write a lakehouse's Files area over OneLake's ADLS Gen2 "DFS" protocol.

OneLake speaks the Azure Data Lake Storage Gen2 protocol, so writing a file is three
calls: create an empty file, append the bytes in chunks, then flush at the final
length to commit it. Listing is one paged call per directory tree. A token for the
Storage resource is all it needs.

The raw zone is copied file by file with its own relative paths kept
(`raw/<provider>/<dataset>/[<partition>/]<file>`), so a raw path means the same thing in
the lakehouse as it does on disk. Raw files are never edited once landed (D-002), so a
file that already exists remotely with the same size is skipped: reruns send only what
is new.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator
from pathlib import Path

import requests

from merx_fabric import auth

ENDPOINT = "https://onelake.dfs.fabric.microsoft.com"
API_VERSION = "2023-11-03"
CHUNK_BYTES = 8 * 1024 * 1024


def _chunks(path: Path, size: int) -> Iterator[bytes]:
    with path.open("rb") as handle:
        while block := handle.read(size):
            yield block


class OneLake:
    """One lakehouse's storage, addressed by paths relative to the item root
    (`Files/...` or `Tables/...`)."""

    def __init__(
        self,
        workspace_id: str,
        lakehouse_id: str,
        token_provider: Callable[[], str] = lambda: auth.token(auth.STORAGE_SCOPE),
        session: requests.Session | None = None,
    ) -> None:
        self._filesystem = f"{ENDPOINT}/{workspace_id}"
        self._root = f"{self._filesystem}/{lakehouse_id}"
        self._item = lakehouse_id
        self._token = token_provider
        self._session = session or requests.Session()

    def _call(self, method: str, url: str, **kwargs) -> requests.Response:
        headers = {"Authorization": f"Bearer {self._token()}", "x-ms-version": API_VERSION}
        headers.update(kwargs.pop("headers", {}))
        response = self._session.request(method, url, headers=headers, timeout=300, **kwargs)
        if response.status_code >= 400:
            raise RuntimeError(f"{method} {url} -> {response.status_code}: {response.text[:300]}")
        return response

    def upload_bytes(self, payload: bytes, remote_path: str) -> int:
        """Write `payload` to `remote_path`, replacing any file already there."""
        url = f"{self._root}/{remote_path}"
        self._call("PUT", f"{url}?resource=file")
        if payload:
            self._call("PATCH", f"{url}?action=append&position=0", data=payload)
        self._call("PATCH", f"{url}?action=flush&position={len(payload)}")
        return len(payload)

    def upload(self, local: Path, remote_path: str) -> int:
        """Write a local file to `remote_path`, in chunks, replacing any file there."""
        url = f"{self._root}/{remote_path}"
        # PUT ?resource=file creates the file and any missing parent directories.
        self._call("PUT", f"{url}?resource=file")
        position = 0
        for block in _chunks(local, CHUNK_BYTES):
            self._call("PATCH", f"{url}?action=append&position={position}", data=block)
            position += len(block)
        self._call("PATCH", f"{url}?action=flush&position={position}")
        return position

    def list_files(self, directory: str) -> dict[str, int]:
        """Every file under `directory` (recursively): relative path -> size in bytes.

        Paths come back relative to the item root, like `Files/raw/eia/...`. A
        directory that does not exist yet lists as empty.
        """
        files: dict[str, int] = {}
        continuation: str | None = None
        while True:
            params = {
                "resource": "filesystem",
                "recursive": "true",
                "directory": f"{self._item}/{directory}",
            }
            if continuation:
                params["continuation"] = continuation
            try:
                response = self._call("GET", self._filesystem, params=params)
            except RuntimeError as error:
                if "404" in str(error):
                    return {}
                raise
            for entry in response.json().get("paths", []):
                if entry.get("isDirectory") == "true":
                    continue
                name = entry["name"].removeprefix(f"{self._item}/")
                files[name] = int(entry.get("contentLength", 0))
            continuation = response.headers.get("x-ms-continuation")
            if not continuation:
                return files

    def read(self, remote_path: str) -> bytes:
        return self._call("GET", f"{self._root}/{remote_path}").content


def plan_upload(local_root: Path, prefix: str, remote: dict[str, int]) -> list[tuple[Path, str]]:
    """The local files under `local_root` that are missing remotely (or differ in size),
    each paired with its remote path `<prefix>/<path relative to local_root>`."""
    todo = []
    for local in sorted(p for p in local_root.rglob("*") if p.is_file()):
        remote_path = f"{prefix}/{local.relative_to(local_root).as_posix()}"
        if remote.get(remote_path) != local.stat().st_size:
            todo.append((local, remote_path))
    return todo
