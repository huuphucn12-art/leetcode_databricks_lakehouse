import time
import random
from utility.times import is_valid_second_timestamp
from .utils import load_incremental_data_into_bronze, post_with_retry

def fetch_submissions(session, mode="full"):
    if mode == "none":
        return []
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
    submission_data = []

    while True:
        variables = {"offset": offset, "limit": limit, "lastKey": ""}
        data = post_with_retry(session, {"query": query, "variables": variables})
        page = data.get("submissionList") or {}
        submissions = page.get("submissions") or []

        if not submissions:
            if offset == 0:
                raise RuntimeError("No submissions returned; check LEETCODE_SESSION")
            return submission_data

        for sub in submissions:
            if mode == "update" and not is_valid_second_timestamp(int(sub["timestamp"]), mode="DAY"):
                return submission_data
            submission_data.append(sub)

        if not page.get("hasNext"):
            return submission_data

        offset += limit
        print(f"      Successfully retrieved {len(submission_data)} submissions")
        time.sleep(1 + random.uniform(0, 2))

def process_rtb_submission_information(path, logger, session, mode):
    logger.info(f"Starting submission dataset load")

    print(f"  --- Fetching submission data ---")
    data = fetch_submissions(session, mode)
    print(f"  --- Fetch completed: {len(data)} submission retrieved ---")

    print(f"  --- Loading submission into bronze ---")
    load_incremental_data_into_bronze(data,path,key = "id")
    logger.info(f"Loading process finished. Summary: numOutputRows={len(data)}\n")
