import time
import random

from utility.times import *
from utility.rtb_runner import RtbRunner

GRAPHQL_URL = "https://leetcode.com/graphql"

def fetch_submissions(session,logger, mode="full"):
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
                    submissionList = data.get("data", {}).get("submissionList",{})
                    hasNext = submissionList.get("hasNext",False)
                    submissions = submissionList.get("submissions", [])

                    if not submissions:
                        logger.error("Your leetcode_session is expired, please update in unity catalog secrets")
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
                    logger.error(
                        f"LeetCode cookie is expired or unauthorized: http_status={response.status_code}",
                    )
                    return []

                elif response.status_code == 429:
                    if attempt == max_retries:
                        logger.error(
                            f"Rate limit while fetching submissions; retries exhausted: offset={offset}",
                        )
                        return []
                    logger.warning(
                        f"HTTP 429 while fetching submissions; offset={offset}, retry attempt={attempt + 1}/{max_retries}",
                    )
                    time.sleep(2)

                else:
                    logger.error(
                        f"API connection error while fetching submissions: offset={offset}, http_status={response.status_code}",
                    )
                    return []

            except Exception as e:
                logger.exception(
                    f"Exception while fetching submissions: offset={offset}, mode={mode}, exception_type={type(e).__name__}, error={e}",
                )
                return []

def process_rtb_submission_information(runner: RtbRunner):
    runner.logger.info(f"Starting dataset load: dataset={runner.dataset_name}, path={runner.bronze_storage_path}")

    print(f"  --- Fetching {runner.dataset_name} data ---")
    data = fetch_submissions(runner.session, runner.logger, runner.get_fetching_type())
    print(f"  --- Fetch completed: {len(data)} {runner.dataset_name} retrieved ---")

    print(f"  --- Loading {runner.dataset_name} into bronze ---")
    status = runner.load_data_into_bronze(data,key="sub_id",mode="merge")

    runner.logger.info(f"Summary: numOutputRows={runner.get_num_ouput_rows(status)}\n")
