import pytest
from query_data import fetch_leetcode_data, load_graphql_query

QUERY_CASES = [
    ("allContests", {}),
    ("getContestInfo", {"contestSlug": "weekly-contest-162"}),
    ("getDailyChallengePast", {"year": 2024, "month": 12}),
    ("getProblems", {"categorySlug": "", "skip": 0, "limit": 1, "filters": {}}),
    ("pastContests", {"pageNo": 1}),
    ("questionOfToday", {}),
    ("submissionList", {"offset": 0, "limit": 1, "lastKey": ""}),
]

@pytest.mark.parametrize(("query_name","variables"),QUERY_CASES)
def test_leetcode_graphql_query(query_name, variables):
    query = load_graphql_query(query_name)
    data, message = fetch_leetcode_data(query, variables)

    assert message == "", f"{query_name}: {message}"
    assert data is not None, f"{query_name}: GraphQL response did not contain data."
