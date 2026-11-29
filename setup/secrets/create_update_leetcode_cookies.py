import os
from typing import Any
import requests
from dotenv import load_dotenv, find_dotenv
from databricks.sdk import WorkspaceClient

CATALOG = "leetprod"
SCHEMA = "bronze"

load_dotenv(find_dotenv(), override=True)
w = WorkspaceClient()
HOST = w.config.host
AUTHORIZATION = w.config.authenticate().get("Authorization")

secrets = {
    "leetcode_csrf_token": os.getenv("leetcode_csrf_token", ""),
    "leetcode_session": os.getenv("leetcode_session", ""),
}


def _check_response(resp: requests.Response) -> dict[str, Any]:
    if not resp.ok:
        raise RuntimeError(
            f"Databricks API error (HTTP {resp.status_code}): {resp.text}"
        )
    return resp.json()


def upsert_uc_secret(
    host: str,
    authorization: str,
    catalog_name: str,
    schema_name: str,
    secret_name: str,
    value: str,
    timeout: int = 30,
) -> dict[str, Any]:

    if not value:
        raise ValueError(f"Please type your '{secret_name}' in .env file")

    base_url = f"{host}/api/2.1/unity-catalog/secrets"
    full_name = f"{catalog_name}.{schema_name}.{secret_name}"
    headers = {
        "Authorization": authorization,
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
            "catalog_name": catalog_name,
            "schema_name": schema_name,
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


if __name__ == "__main__":

    for key, value in secrets.items():
        upsert_uc_secret(HOST, AUTHORIZATION, CATALOG, SCHEMA, key, value)
