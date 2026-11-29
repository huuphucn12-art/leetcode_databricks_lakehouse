import time
from utils import *

GRAPHQL_URL = "https://leetcode.com/graphql"


def get_full_contest_list(session,logger):
    query = """
        query allContests {
            allContests {
                title
                titleSlug
                startTime
            }
        }
    """
    max_retries = 3
    payload = {"query": query, "variables": {}}
    for attempt in range(4):
        try:
            response = session.post(GRAPHQL_URL, json=payload)
            response.raise_for_status()

            if response.status_code == 200:
                data = response.json()
                allContests = data.get("data", {}).get("allContests", [])
                return allContests

            elif response.status_code == 429:
                if attempt == max_retries:
                    logger.error(
                        f"Rate limit while fetching all contest data; retries exhausted"
                    )
                    return []
                logger.warning(
                    f"HTTP 429 while fetching all contest data; retry attempt={attempt + 1}/{max_retries}",
                )
                time.sleep(2)

            else:
                logger.error(
                    f"API connection error while fetching all contest data: http_status={response.status_code}",
                )
                return []
        except Exception as e:
            logger.exception(
                f"Exception while fetching all contest data: exception_type={type(e).__name__}, error={e}",
            )
            return []



def get_update_contest_list(session,logger):
    numPage = 1
    contest_list = []
    max_retries = 3
    query = """
        query pastContests($pageNo: Int) {
            pastContests(pageNo: $pageNo) {
                data {
                    title
                    titleSlug
                    startTime
                }
            }
        }
    """
    payload = {"query": query, "variables": {"pageNo": numPage}}

    for attempt in range(4):
        try:
            response = session.post(GRAPHQL_URL, json=payload)
            response.raise_for_status()

            if response.status_code == 200:
                data = response.json()
                contests = data.get("data", {}).get("pastContests", {}).get("data", [])
                for contest in contests:
                    timestamp = contest.get("startTime")
                    if not is_valid_second_timestamp(timestamp, "WEEK"):
                        return contest_list
                    contest_list.append(contest)

            elif response.status_code == 429:
                if attempt == max_retries:
                    logger.error(
                        f"Rate limit while fetching updated contest data; retries exhausted"
                    )
                    return []
                logger.warning(
                    f"HTTP 429 while fetching updated contest data; retry attempt={attempt + 1}/{max_retries}",
                )
                time.sleep(2)

            else:
                logger.error(
                    f"API connection error while fetching updated contest data: http_status={response.status_code}",
                )
                return []
        except Exception as e:
            logger.exception(
                f"Exception while fetching updated contest data: exception_type={type(e).__name__}, error={e}",
            )
            return []



def get_detail_contest_data(session, contest_slug, logger):
    query = """
        query getContestInfo($contestSlug: String!) {
            contest(titleSlug: $contestSlug) {
                questions {
                    questionId
                    credit
                }
            }
        }
    """
    payload = {"query": query, "variables": {"contestSlug": contest_slug}}

    max_retries = 3
    for attempt in range(4):
        try:
            response = session.post(GRAPHQL_URL, json=payload)
            response.raise_for_status()

            if response.status_code == 200:
                data = response.json()
                contests = data.get("data", {}).get("contest",{})
                questions = contests.get("questions", [])
                return questions

            elif response.status_code == 429:
                if attempt == max_retries:
                    logger.error(
                        f"Rate limit while fetching contest detail; retries exhausted: contest_slug={contest_slug}",
                    )
                    return []
                logger.warning(
                    f"HTTP 429 while fetching contest detail; contest_slug={contest_slug}, retry attempt={attempt + 1}/{max_retries}",
                )
                time.sleep(2)

            else:
                logger.error(
                    f"API connection error while fetching contest detail: contest_slug={contest_slug}, http_status={response.status_code}",
                )
                return []

        except Exception as e:
            logger.exception(
                f"Exception while getting contest detail: contest_slug={contest_slug}, exception_type={type(e).__name__}, error={e}",
            )
            return []


def fetch_contest_data(session,logger,mode):
    if mode == "full":
        contest_list = get_full_contest_list(session,logger)
    elif mode == "update":
        contest_list = get_update_contest_list(session,logger)
    else:
        contest_list = []

    contest_data = []
    for idx, contest in enumerate(contest_list, start=1):
        titleSlug = contest.get("titleSlug")
        questions = get_detail_contest_data(session, titleSlug, logger)

        contest_data.append(
            {
                "title": contest.get("title"),
                "titleSlug": contest.get("titleSlug"),
                "startTime": str(contest.get("startTime")),
                "questions": questions,
            }
        )
        if idx % 20 == 0:
            print(f"      Successfully retrieved detail for {len(contest_data)} contests...")
    return contest_data


def process_rtb_contest_information(spark, dbutils, logger, dataset_name, session, path):
    contest_data = []

    logger.info(f"Starting dataset load: dataset={dataset_name}, path={path}")

    print(f"  === Fetching {dataset_name} data, please wait... ===")
    if is_empty_data(dbutils, path):
        print("  # Uploading FULL data #")
        contest_data = fetch_contest_data(session, logger,"full")
    else:
        if is_valid_weekend():
            print("  # Uploading UPDATE data #")
            contest_data = fetch_contest_data(session, logger, "update")
        else:
            print(f"  # Not a weekend or empty folder. Skipped {dataset_name} Load #")
    print(f"  === Fetch completed: {len(contest_data)} {dataset_name} retrieved ===")

    print(f"  === Merging {dataset_name} into bronze ===")
    merge_data_into_bronze(spark,logger, contest_data, path, key="titleSlug")
    print("  === Merging Completed ===")

    logger.info(f"Summary: numOutputRows={get_num_ouput_rows(spark,path)}\n")
