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
        "leetcode_csrf_token": os.getenv("leetcode_csrf_token", ""),
        "leetcode_session": os.getenv("leetcode_session", ""),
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
