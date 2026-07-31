"""
Auth verification test for Intercom connector.
Run this script to verify your credentials are correctly configured.

Usage:
    # via env var (inline JSON):
    CONNECTOR_TEST_CONFIG_JSON='{"access_token":"..."}' \\
        python tests/unit/sources/intercom/auth_test.py

    # via env var (path to a JSON file at any location):
    CONNECTOR_TEST_CONFIG_PATH=~/secrets/intercom.json \\
        python tests/unit/sources/intercom/auth_test.py

Notes:
    - Intercom tokens are region-scoped. If the config does not include a
      "region" (or "base_url") field, this script defaults to the US host
      and, if that returns an auth/routing error, automatically retries
      against the EU and AU hosts to help identify the correct region.
"""
import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', '..', '..', '..'))

from tests.unit.sources.test_utils import load_config
import requests

API_VERSION = "2.16"

REGION_HOSTS = {
    "us": "https://api.intercom.io",
    "eu": "https://api.eu.intercom.io",
    "au": "https://api.au.intercom.io",
}


def _resolve_access_token(config: dict) -> str:
    for key in ("access_token", "token", "api_token"):
        if config.get(key):
            return config[key]
    raise RuntimeError(
        "No access token found in config. Expected one of: "
        "'access_token', 'token', 'api_token'."
    )


def _probe_host(base_url: str, headers: dict) -> requests.Response:
    return requests.get(
        f"{base_url}/me",
        headers=headers,
        timeout=10,
    )


def test_auth():
    """Verify supplied credentials are valid by making a simple API call."""
    config = load_config()  # honors CONNECTOR_TEST_CONFIG_JSON / _PATH env vars

    access_token = _resolve_access_token(config)
    headers = {
        "Authorization": f"Bearer {access_token}",
        "Accept": "application/json",
        "Intercom-Version": config.get("api_version", API_VERSION),
    }

    # Determine which host to try first.
    if config.get("base_url"):
        primary_host = config["base_url"].rstrip("/")
        primary_region_label = f"custom base_url ({primary_host})"
    else:
        region = str(config.get("region", "us")).lower()
        primary_host = REGION_HOSTS.get(region, REGION_HOSTS["us"])
        primary_region_label = f"region='{region}' -> {primary_host}"

    print(f"Trying Intercom host for supplied config: {primary_region_label}")
    response = _probe_host(primary_host, headers)

    if response.status_code == 200:
        body = response.json()
        print(f"Authentication successful! Connected to Intercom.")
        print(f"   Host: {primary_host}")
        print(f"   Authenticated as: {body.get('email') or body.get('name') or body.get('id')}")
        return True

    print(f"Primary host returned HTTP {response.status_code}: {response.text[:300]}")

    if response.status_code not in (401, 403, 404) or config.get("base_url"):
        # Not an auth/routing-shaped failure, or base_url was explicitly
        # pinned -- don't bother probing other regions.
        print(f"Unexpected response: HTTP {response.status_code}")
        return False

    # Auth failed on the primary host and no explicit base_url was set --
    # sweep the other regional hosts to see if the token belongs elsewhere.
    print("\nAuth/routing error on primary host. Probing other regional hosts "
          "since Intercom tokens are region-scoped and region was not "
          "explicitly configured...")

    tried_host = primary_host
    for region_name, host in REGION_HOSTS.items():
        if host == tried_host:
            continue
        print(f"  Trying {region_name} host: {host} ...")
        resp = _probe_host(host, headers)
        if resp.status_code == 200:
            body = resp.json()
            print(f"  SUCCESS on {region_name} host!")
            print(f"     Authenticated as: {body.get('email') or body.get('name') or body.get('id')}")
            print(f"\nThe token belongs to the '{region_name}' region. "
                  f"Add \"region\": \"{region_name}\" to the connector config "
                  f"(dev_config.json) so future runs use {host} directly.")
            return True
        else:
            print(f"  {region_name} host also failed: HTTP {resp.status_code}")

    print("\nAuthentication failed on all regional hosts (US, EU, AU). "
          "Check that the access token is valid and not expired/revoked.")
    return False


if __name__ == "__main__":
    success = test_auth()
    sys.exit(0 if success else 1)
