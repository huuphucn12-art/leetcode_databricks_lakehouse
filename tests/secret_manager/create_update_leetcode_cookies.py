# Note: The purpose of this file is to update Leetcode cookies.
# When leetcode_session testcase failed, the scripts automatically triggers a callback to update
# the new values in the .env file or repository secrets
#
# If you want to update them by manualy, uncomment the last code line then run: 
# python tests\secret_manager\create_update_leetcode_cookies.py--catalog leetprod --bronze bronze --silver silver --gold gold --storage storage --quarantine quarantine

import os
from typing import Any
import requests
from databricks.sdk import WorkspaceClient
from utility.args import parse_args

agrs = parse_args()
CATALOG = agrs.catalog
SCHEMA = agrs.bronze

w = WorkspaceClient()
HOST = w.config.host
AUTHORIZATION = w.config.authenticate().get("Authorization")

def _check_response(resp: requests.Response) -> dict[str, Any]:
    if not resp.ok:
        raise RuntimeError(
            f"Databricks API error (HTTP {resp.status_code}): {resp.text}"
        )
    return resp.json()

def get_leetcode_cookies_session():
    return {
        "LEETCODE_CSRF_TOKEN": os.getenv("LEETCODE_CSRF_TOKEN"),
        "LEETCODE_SESSION": os.getenv("LEETCODE_SESSION"),
    }

def upsert_uc_secret(
    secret_name: str,
    value: str,
    timeout: int = 30,
) -> dict[str, Any]:

    if not value:
        raise ValueError(f"Please type your '{secret_name}' in .env file")

    base_url = f"{HOST}/api/2.1/unity-catalog/secrets"
    full_name = f"{CATALOG}.{SCHEMA}.{secret_name}"
    headers = {
        "Authorization": AUTHORIZATION,
        "Content-Type": "application/json",
    }

    payload = {"value": value}

    patch_resp = requests.patch(
        f"{base_url}/{full_name}",
        headers=headers,
        params={"update_mask": "*"},
        json=payload,
        timeout=timeout,
    )

    if patch_resp.status_code == 200:
        print(f"✅ Updated: {full_name}")
        return patch_resp.json()

    if patch_resp.status_code == 404:
        post_payload = {
            "catalog_name": CATALOG,
            "schema_name": SCHEMA,
            "name": secret_name,
            "value": value,
        }

        post_resp = requests.post(
            base_url,
            headers=headers,
            json=post_payload,
            timeout=timeout,
        )
        data = _check_response(post_resp)
        print(f"🆕 Created: {full_name}")
        return data

    return _check_response(patch_resp)


def process_secrets_in_catalog():
    secrets = get_leetcode_cookies_session()
    for key, value in secrets.items():
        upsert_uc_secret(key, value)
# process_secrets_in_catalog()