import requests
from pathlib import Path

GRAPHQL_DIR = Path(__file__).resolve().parents[1] / "graphql"


def load_graphql_query(query_name):
    return (GRAPHQL_DIR / f"{query_name}.gql").read_text(encoding="utf-8")


def fetch_leetcode_data(query, variables=None):
    response_url = "https://leetcode.com/graphql"
    payload = {
        "query": query,
        "variables": variables or {},
    }

    try:
        response = requests.post(response_url, json=payload, timeout=15)
        response.raise_for_status()
        json_data = response.json()
    except requests.exceptions.RequestException as exc:
        return None, f"Network Error: {exc}"
    except ValueError as exc:
        return None, f"Invalid JSON response: {exc}"

    if not isinstance(json_data, dict):
        return (
            None,
            f"Invalid GraphQL response: expected an object, got {type(json_data).__name__}",
        )

    if json_data.get("errors"):
        return None, f"GraphQL Error: {json_data['errors']}"

    return json_data.get("data"), ""
