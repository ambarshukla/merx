"""Microsoft Entra ID tokens for the Fabric REST, OneLake and SQL endpoints.

One interactive browser sign-in, then silent refresh. The flow uses
a public client application, so there is no client secret anywhere: the user
proves who they are in a browser, and every call made afterwards runs with
exactly that user's permissions, nothing broader.

The client id is the well-known public id of the Azure CLI. It is
pre-authorised for the Fabric, Storage, SQL and Azure Resource Manager (ARM)
resources in every tenant, which is why `az account get-access-token
--resource ...` works for all of them; reusing it avoids registering an
application for a single-user tool.
A refresh token from that sign-in is valid for any of those resources, so a
single sign-in covers every scope below.

The token cache is encrypted at rest with the operating system's user-scoped
store (DPAPI on Windows) via msal-extensions, and lives outside the repository.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

import msal
from msal_extensions import PersistedTokenCache, build_encrypted_persistence

AZURE_CLI_CLIENT_ID = "04b07795-8ddb-461a-bbee-02f9e1bf7b46"
# "organizations" rather than a tenant id: the user's own work account picks
# the tenant at sign-in, so no tenant identifier is ever written to the repo.
AUTHORITY = "https://login.microsoftonline.com/organizations"

FABRIC_SCOPE = "https://api.fabric.microsoft.com/.default"
STORAGE_SCOPE = "https://storage.azure.com/.default"
SQL_SCOPE = "https://database.windows.net/.default"
ARM_SCOPE = "https://management.azure.com/.default"


class NotSignedInError(RuntimeError):
    """No cached account: run `merx-fabric login` first."""


def _cache_path() -> Path:
    """`MERX_FABRIC_TOKEN_CACHE` if set (to share one sign-in between tools on a
    machine), else a file under the user's local application data."""
    configured = os.environ.get("MERX_FABRIC_TOKEN_CACHE")
    base = os.environ.get("LOCALAPPDATA") or str(Path.home() / ".cache")
    path = Path(configured) if configured else Path(base) / "merx-fabric" / "msal_token_cache.bin"
    path.parent.mkdir(parents=True, exist_ok=True)
    return path


def _app() -> msal.PublicClientApplication:
    cache = PersistedTokenCache(build_encrypted_persistence(str(_cache_path())))
    return msal.PublicClientApplication(AZURE_CLI_CLIENT_ID, authority=AUTHORITY, token_cache=cache)


def login(device_code: bool = False) -> str:
    """Interactive sign-in; returns the signed-in username.

    The default opens the system browser (authorization code with PKCE,
    redirected to a one-off localhost port). The device-code flow is kept
    behind a flag for machines with no browser, but tenants on Entra ID
    security defaults may block it outright (AADSTS530035): it is a common
    phishing vector, so Microsoft treats it as unsafe there.
    """
    app = _app()
    if not device_code:
        result = app.acquire_token_interactive(scopes=[FABRIC_SCOPE], prompt="select_account")
        if "access_token" not in result:
            raise RuntimeError(f"sign-in failed: {result.get('error_description')}")
        return result.get("id_token_claims", {}).get("preferred_username", "<unknown>")
    flow = app.initiate_device_flow(scopes=[FABRIC_SCOPE])
    if "user_code" not in flow:
        raise RuntimeError(f"device flow failed to start: {flow.get('error_description')}")
    # The message names the URL and the code; flush so a backgrounded
    # process shows it before blocking on the poll.
    print(flow["message"], flush=True)
    result = app.acquire_token_by_device_flow(flow)
    if "access_token" not in result:
        raise RuntimeError(f"sign-in failed: {result.get('error_description')}")
    return result.get("id_token_claims", {}).get("preferred_username", "<unknown>")


def token(scope: str = FABRIC_SCOPE) -> str:
    """A valid access token for `scope`, refreshed silently from the cache."""
    app = _app()
    accounts = app.get_accounts()
    if not accounts:
        raise NotSignedInError("not signed in: run `merx-fabric login`")
    result = app.acquire_token_silent([scope], account=accounts[0])
    if not result or "access_token" not in result:
        detail = (result or {}).get("error_description", "no cached refresh token")
        raise NotSignedInError(f"silent token refresh failed ({detail}): run `merx-fabric login`")
    return result["access_token"]


def signed_in_user() -> str | None:
    accounts = _app().get_accounts()
    return accounts[0].get("username") if accounts else None


if __name__ == "__main__":  # pragma: no cover - manual convenience
    print(login(), file=sys.stderr)
