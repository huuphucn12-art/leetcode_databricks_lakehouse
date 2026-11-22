import os
from dotenv import load_dotenv, find_dotenv
from connectivity import *

load_dotenv(find_dotenv(), override=True)

def test_databricks_sql_connector():
    server_hostname, http_path, access_token = databricks_get_credential()
    assert server_hostname, "Please login your Databricks account in the terminal"
    assert http_path, "Please login your Databricks account in the terminal"
    assert access_token, "Please login your Databricks account in the terminal"

    connected_sql, message_sql = databricks_sql_connector(server_hostname, http_path, access_token)
    assert connected_sql, message_sql


def test_leetcode_cookies_session():
    leetcode_session, csrf_token = leetcode_get_cookies_session()
    assert leetcode_session, "LEETCODE_SESSION must be set in .env"
    assert csrf_token, "LEETCODE_CSRF_TOKEN must be set in .env"

    user_status = leetcode_check_expired_cookies(leetcode_session,csrf_token)
    assert user_status, "LeetCode did not return user status; check the session cookies"
    assert user_status.get("isSignedIn") is True, "LeetCode session is invalid or expired; refresh LEETCODE_SESSION and LEETCODE_CSRF_TOKEN"
    assert user_status.get("username"), "LeetCode session did not return an authenticated username"

if __name__ == "__main__":
    test_databricks_sql_connector()
    test_leetcode_cookies_session()