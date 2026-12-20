"""Deploy the item definitions under `fabric/workspace/` to a Fabric workspace.

`fabric/workspace/` uses the folder layout Fabric's own Git integration writes
(`<name>.<Type>/` holding `.platform` plus the item's definition files), so the same
folder can later be synced by Git integration without being reshaped. Until then this
module is the deployer: it reads each item folder and creates or updates the item
through the REST API. Lakehouses are created through their own endpoint, because
schema support (`bronze`/`silver` as real schemas) is a creation-time option.

**References (D-035).** Ids differ in every workspace, and the list of files a
pipeline fetches belongs to the contracts, not to the pipeline. The files in the repo
therefore say `{{workspace.id}}`, `{{Lakehouse:lh_merx}}`, `{{Notebook:nb_bronze}}`,
`{{Connection:<name>}}` (a tenant-level connection by display name) or
`{{Sources:<host>}}` (the contracts fetched from that host, as an escaped JSON array
for a pipeline parameter's default), and the deployer substitutes the target's values.
A reference that does not resolve stops the deploy. Items deploy lakehouses first,
then environments, then notebooks, then pipelines, so every id an item names already
exists.

**Environments (D-042)** hold the Python libraries notebooks need beyond the runtime. A
changed definition only takes effect once published, which installs the libraries and
takes minutes, so an environment is updated and published only when its files differ
from what the workspace holds.
"""

from __future__ import annotations

import base64
import json
import re
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

from merx_fabric.api import FabricClient

WORKSPACE_DIR = Path(__file__).resolve().parents[2] / "workspace"

#: Deploy order by item type; anything not listed goes last.
DEPLOY_ORDER = {"Lakehouse": 0, "Environment": 1, "Notebook": 2, "DataPipeline": 3}

#: Definition files whose `{{...}}` references are resolved.
TEXT_WITH_REFERENCES = {".json", ".py"}

_REFERENCE = re.compile(r"\{\{([^{}]+)\}\}")

Lookup = Callable[[str], str | None]


class UnresolvedReferenceError(ValueError):
    """An item definition names something the target workspace does not have."""


def references(text: str) -> set[str]:
    return set(_REFERENCE.findall(text))


def resolve_references(text: str, lookup: Lookup) -> str:
    """Replace every `{{reference}}` with `lookup(reference)`; refuse any that resolve to None."""
    missing = sorted(ref for ref in references(text) if lookup(ref) is None)
    if missing:
        raise UnresolvedReferenceError(f"cannot resolve {missing} in the target workspace")
    return _REFERENCE.sub(lambda match: str(lookup(match.group(1))), text)


@dataclass(frozen=True)
class ItemFolder:
    path: Path
    display_name: str
    type: str

    def parts(self, lookup: Lookup | None = None) -> list[dict[str, str]]:
        """Every file in the folder as an inline base64 definition part.

        With `lookup`, `{{...}}` references in text files are resolved first.
        """
        parts = []
        for file in sorted(self.path.rglob("*")):
            if not file.is_file():
                continue
            payload = file.read_bytes()
            if lookup is not None and file.suffix in TEXT_WITH_REFERENCES:
                payload = resolve_references(payload.decode("utf-8"), lookup).encode("utf-8")
            parts.append(
                {
                    "path": file.relative_to(self.path).as_posix(),
                    "payload": base64.b64encode(payload).decode("ascii"),
                    "payloadType": "InlineBase64",
                }
            )
        return parts


def item_folders(root: Path = WORKSPACE_DIR) -> list[ItemFolder]:
    folders = []
    for platform_file in sorted(root.glob("*/.platform")):
        metadata = json.loads(platform_file.read_text(encoding="utf-8"))["metadata"]
        folder = platform_file.parent
        expected = f"{metadata['displayName']}.{metadata['type']}"
        if folder.name != expected:
            raise ValueError(f"{folder.name}: .platform says {expected}")
        folders.append(ItemFolder(folder, metadata["displayName"], metadata["type"]))
    return folders


def workspace_lookup(
    client: FabricClient,
    workspace_id: str,
    sources: Lookup = lambda host: None,
) -> Lookup:
    """Resolves `workspace.id`, `<Type>:<name>`, `Connection:<name>` and, through
    `sources`, `Sources:<host>`."""
    cache: dict[str, str | None] = {}

    def lookup(reference: str) -> str | None:
        if reference not in cache:
            if reference.startswith("Sources:"):
                cache[reference] = sources(reference.removeprefix("Sources:"))
            else:
                cache[reference] = _resolve(client, workspace_id, reference)
        return cache[reference]

    return lookup


def _resolve(client: FabricClient, workspace_id: str, reference: str) -> str | None:
    if reference == "workspace.id":
        return workspace_id
    item_type, _, name = reference.partition(":")
    if item_type == "Connection":
        return client.connection_id(name)
    item = client.find_item(workspace_id, name, item_type)
    return item.id if item else None


def deploy(
    client: FabricClient,
    workspace_id: str,
    sources: Lookup,
    root: Path = WORKSPACE_DIR,
) -> dict[str, str]:
    """Create or update every item, in dependency order."""
    deployed: dict[str, str] = {}
    lookup = workspace_lookup(client, workspace_id, sources)
    for folder in sorted(item_folders(root), key=lambda f: DEPLOY_ORDER.get(f.type, 99)):
        if folder.type == "Lakehouse":
            item_id = client.ensure_lakehouse(workspace_id, folder.display_name)
        elif folder.type == "Environment":
            item_id = _deploy_environment(client, workspace_id, folder, lookup)
        else:
            item_id = client.upsert_item(
                workspace_id, folder.display_name, folder.type, folder.parts(lookup)
            )
        deployed[f"{folder.display_name}.{folder.type}"] = item_id
    return deployed


def environment_changed(wanted: list[dict[str, str]], current: dict[str, bytes]) -> bool:
    """Whether an environment's library or settings files differ from the workspace's.
    `.platform` is left out: the workspace rewrites its logical id."""
    mine = {p["path"]: base64.b64decode(p["payload"]) for p in wanted if p["path"] != ".platform"}
    theirs = {path: data for path, data in current.items() if path != ".platform"}
    return mine != theirs


def _deploy_environment(
    client: FabricClient, workspace_id: str, folder: ItemFolder, lookup: Lookup
) -> str:
    parts = folder.parts(lookup)
    existing = client.find_item(workspace_id, folder.display_name, "Environment")
    if existing and not environment_changed(
        parts, client.item_definition(workspace_id, existing.id)
    ):
        return existing.id
    item_id = client.upsert_item(workspace_id, folder.display_name, folder.type, parts)
    client.publish_environment(workspace_id, item_id)
    return item_id
