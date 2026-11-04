import os
import time
import random
import requests
from dotenv import load_dotenv, find_dotenv
from src.scripts.pipeline.raw_to_bronze.utils import *
from src.config import *

load_dotenv(find_dotenv(), override=True)

SESSION = os.getenv("LEETCODE_SESSION")
CSRF = os.getenv("LEETCODE_CSRF_TOKEN")
GRAPHQL_URL = "https://leetcode.com/graphql"

path_submission = f"{BRONZE_DIR}submission"
session = requests.Session()
session.cookies.set("LEETCODE_SESSION", SESSION, domain="leetcode.com")
session.cookies.set("csrftoken", CSRF, domain="leetcode.com")
session.headers.update(
    {
        "x-csrftoken": CSRF,
        "referer": "https://leetcode.com/submissions/",
    }
)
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


def fetch_leetcode_submissions(mode="full"):
    offset = 0
    limit = 20
    current_wait = 2.5
    max_retries = 3
    retry_count = 0
    sub_data = []
    stop_fetching = False
    print(f"  === Connecting to Leetcode User Submission ({mode.upper()} MODE) ===")
    print("  --- Fetching data, please wait... ---")

    while True:
        try:
            variables = {"offset": offset, "limit": limit, "lastKey": ""}
            payload = {"query": query, "variables": variables}
            response = session.post(GRAPHQL_URL, json=payload)

            if response.status_code == 200:
                data = response.json()
                submissionList = data.get("data", {}).get("submissionList")
                hasNext = submissionList.get("hasNext")
                submissions = submissionList.get("submissions")

                if not submissions:
                    break

                if mode == "full":
                    sub_data.extend(submissions)
                else:
                    for sub in submissions:
                        timestamp = int(sub.get("timestamp"))
                        if not is_valid_second_timestamp(timestamp, mode="DAY"):
                            stop_fetching = True
                            break
                        sub_data.append(sub)

                print(f"      Successfully retrieved {len(sub_data)} submissions")
                if stop_fetching or not hasNext:
                    print(
                        f"  --- Fetch completed: {len(sub_data)} submissions retrieved ---"
                    )
                    return sub_data

                retry_count = 0
                offset += limit
                time.sleep(1 + random.uniform(0, 2))

            elif response.status_code == 401:
                print("Your Leetcode_Cookie is expired or unauthorized !!!")
                print(
                    "Please update CSRFTOKEN, LEETCODE_SESSION in Repository secrets...."
                )
                break

            elif response.status_code == 429:
                current_wait += 0.5
                print(
                    f"Too many requests. Automatically increasing delay to {current_wait}s..."
                )
                time.sleep(current_wait)

            else:
                print(f"API connection error: Code {response.status_code}")
                break

        except Exception as e:
            print(f"!!! ERROR while getting user submission: {e}")
            retry_count += 1
            if retry_count > max_retries:
                print("Max retries reached. Stopping extraction.")
                break
            print(f"Retrying ({retry_count}/{max_retries}) in {current_wait}s...")
            time.sleep(current_wait)
            continue


def load_submission_data(spark, dbutils):
    sub_data = []
    is_empty = is_empty_data(dbutils, path_submission)

    if is_empty:
        print("  # Uploading full data #")
        sub_data = fetch_leetcode_submissions(mode="full")
    else:
        print("  # Uploading update data #")
        sub_data = fetch_leetcode_submissions(mode="update")

    if sub_data:
        merge_data_into_bronze(spark, sub_data, path_submission, key="id")

        print("  === Submission data writing completed ===\n")
    else:
        print("  === No data to write ===\n")
