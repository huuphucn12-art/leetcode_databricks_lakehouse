import time
from utility.times import is_valid_second_timestamp
from.utils import load_incremental_data_into_bronze

GRAPHQL_URL = "https://leetcode.com/graphql"


def get_full_contest_list(session):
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
                    print(
                        f"      !!! Rate limit while fetching all contest data; retries exhausted"
                    )
                    return []
                print(
                    f"      !!! HTTP 429 while fetching all contest data; retry attempt={attempt + 1}/{max_retries}",
                )
                time.sleep(2)

            else:
                print(
                    f"      !!! API connection error while fetching all contest data: http_status={response.status_code}",
                )
                return []
        except Exception as e:
            print(
                f"      !!! Exception while fetching all contest data: exception_type={type(e).__name__}, error={e}",
            )
            return []



def get_update_contest_list(session):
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
                    print(
                        f"      !!! Rate limit while fetching updated contest data; retries exhausted"
                    )
                    return []
                print(
                    f"      !!! HTTP 429 while fetching updated contest data; retry attempt={attempt + 1}/{max_retries}",
                )
                time.sleep(2)

            else:
                print(
                    f"      !!! API connection error while fetching updated contest data: http_status={response.status_code}",
                )
                return []
        except Exception as e:
            print(
                f"      !!! Exception while fetching updated contest data: exception_type={type(e).__name__}, error={e}",
            )
            return []



def get_detail_contest_data(session, contest_slug):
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
                    print(
                        f"      !!! Rate limit while fetching contest detail; retries exhausted: contest_slug={contest_slug}",
                    )
                    return []
                print(
                    f"      !!! HTTP 429 while fetching contest detail; contest_slug={contest_slug}, retry attempt={attempt + 1}/{max_retries}",
                )
                time.sleep(2)

            else:
                print(
                    f"      !!! API connection error while fetching contest detail: contest_slug={contest_slug}, http_status={response.status_code}",
                )
                return []

        except Exception as e:
            print(
                f"      !!! Exception while getting contest detail: contest_slug={contest_slug}, exception_type={type(e).__name__}, error={e}",
            )
            return []


def fetch_contest(session,mode):
    if mode == "full":
        contest_list = get_full_contest_list(session)
    elif mode == "update":
        contest_list = get_update_contest_list(session)
    else:
        contest_list = []

    contest_data = []
    for idx, contest in enumerate(contest_list, start=1):
        titleSlug = contest.get("titleSlug")
        questions = get_detail_contest_data(session, titleSlug)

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


def process_rtb_contest_information(path, logger, session, mode):
    logger.info(f"Starting contest dataset load")

    print(f"  --- Fetching contest data ---")
    data = fetch_contest(session, mode)
    print(f"  --- Fetch completed: {len(data)} contest retrieved ---")

    print(f"  --- Loading contest into bronze ---")
    load_incremental_data_into_bronze(data,path)

    logger.info(f"Loading process finished. Summary: numOutputRows={len(data)}\n")
