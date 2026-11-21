import time
import random
from src.utility.rtb_utils import *
from databricks.sdk.runtime import dbutils

dbutils.widgets.text("LEETCODE_SESSION", "")
dbutils.widgets.text("LEETCODE_CSRF_TOKEN", "")

LEETCODE_SESSION = dbutils.widgets.get("LEETCODE_SESSION")
CSRF_TOKEN = dbutils.widgets.get("LEETCODE_CSRF_TOKEN")

GRAPHQL_URL = "https://leetcode.com/graphql"

def fetch_leetcode_submissions(session, mode="full"):
    session.cookies.set("LEETCODE_SESSION", LEETCODE_SESSION, domain="leetcode.com")
    session.cookies.set("csrftoken", CSRF_TOKEN, domain="leetcode.com")

    query = """
        query submissionList($offset: Int!, $limit: Int!, $lastKey: String) {
            submissionList(offset: $offset, limit: $limit, lastKey: $lastKey) {
                hasNext
                submissions {
                id titleSlug statusDisplay lang runtime memory timestamp
                }
            }
        }
    """
    offset = 0
    limit = 20
    max_retries = 3
    submission_data = []

    while True:
        variables = {"offset": offset, "limit": limit, "lastKey": ""}
        payload = {"query": query, "variables": variables}
        for attempt in range(4):
            try:
                response = session.post(GRAPHQL_URL, json=payload)
                response.raise_for_status()

                if response.status_code == 200:
                    data = response.json()
                    submissionList = data.get("data", {}).get("submissionList")
                    hasNext = submissionList.get("hasNext")
                    submissions = submissionList.get("submissions", [])

                    if not submissions:
                        print("!!! Error when getting submission list")
                        return []
                    if mode == "full":
                        submission_data.extend(submissions)
                    if mode == "update":
                        for sub in submissions:
                            timestamp = int(sub.get("timestamp"))
                            if not is_valid_second_timestamp(timestamp, mode="DAY"):
                                return submission_data
                            submission_data.append(sub)
                    if not hasNext:
                        return submission_data

                    offset += limit
                    time.sleep(1 + random.uniform(0, 2))
                    print(
                        f"      Successfully retrieved {len(submission_data)} submissions"
                    )
                    break
                elif response.status_code == 401:
                    print("Your Leetcode_Cookie is expired or unauthorized !!!")
                    print(
                        "Please update CSRFTOKEN, LEETCODE_SESSION in Repository secrets...."
                    )
                    return []

                elif response.status_code == 429:
                    if attempt == max_retries:
                        print(
                            f"!!! Rate limit while fetching {offset} submissions , please try again."
                        )
                        return []
                    print(
                        f"Too many requests. Please wait for 2s. Retry {attempt+1}/{max_retries}"
                    )
                    time.sleep(2)

                else:
                    print(f"API connection error: Code {response.status_code}")
                    return []

            except Exception as e:
                print("!!! Error while fetching submissions data")
                print(e)
                return []


def process_rtb_submission_information(spark, dbutils, session, path):
    print(f"  === Connecting to Leetcode User Submission ===")
    print("  --- Fetching data, please wait... ---")

    submission_data = []
    if is_empty_data(dbutils, path):
        print("  # Uploading full data #")
        submission_data = fetch_leetcode_submissions(session, mode="full")
    else:
        print("  # Uploading update data #")
        submission_data = fetch_leetcode_submissions(session, mode="update")

    if submission_data:
        print(
            f"  --- Fetch completed: {len(submission_data)} submissions retrieved ---"
        )
        if merge_data_into_bronze(spark, submission_data, path, key="id"):
            print("  === Submission data writing completed ===\n")
        else:
            print("!!! Error while merging submission data into bronze\n")
    else:
        print("  === No data to write ===\n")
