import time
from src.utility.config import BRONZE_DIR, GRAPHQL_URL
from src.utility.rtb_utils import *

path_contest = f"{BRONZE_DIR}contest"


def get_full_contest_list(session):
    retry = 3
    query = """
        query allContests {
            allContests {
                title
                titleSlug
                startTime
            }
        }
    """
    payload = {"query": query, "variables": {}}
    for attempt in range(1, retry + 1):
        try:
            response = session.post(GRAPHQL_URL, json=payload)
            response.raise_for_status()

            if response.status_code == 200:
                data = response.json()
                allContests = data.get("data", {}).get("allContests", [])
                print(
                    f"  --- Fetch completed: {len(allContests)} contest retrieved ---"
                )
                return allContests

            elif response.status_code == 429:
                print(f"Too many requests. Please wait for 2s. Retry {attempt}/{retry}")
                time.sleep(2)

            else:
                print(f"API connection error: Code {response.status_code}")
                return []
        except Exception as e:
            print(f"!!! Error while fetching all contest data")
            print(e)
            return []
    print(f"!!! Rate limit while fetching all contest data, please try again.")
    return []


def get_update_contest_list(session):
    numPage = 1
    contest_list = []
    retry = 1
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

    for attempt in range(1, retry + 1):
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
                print(f"Too many requests. Please wait for 2s.Retry {attempt}/{retry}")
                time.sleep(2)

            else:
                print(f"API connection error: Code {response.status_code}")
                return []
        except Exception as e:
            print(f"!!! Error while fetching update contest data")
            print(e)
            return []
    print(f"!!! Rate limit while fetching all contest data, please try again.")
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

    retry = 3
    for attempt in range(1, retry + 1):
        try:
            response = session.post(GRAPHQL_URL, json=payload)
            response.raise_for_status()

            if response.status_code == 200:
                data = response.json()
                contests = data.get("data", {}).get("contest")
                if not contests:
                    print(f"!!! Contest {contest_slug} does not exist !!!")
                    return []
                questions = contests.get("questions", [])
                return questions

            elif response.status_code == 429:
                print(f"Too many requests. Please wait for 2s. Retry {attempt}/{retry}")
                time.sleep(2)

            else:
                print(f"API connection error: Code {response.status_code}")
                return []

        except Exception as e:
            print(f"!!! Error while getting contest detail for {contest_slug}: {e}")
            return []

    print(f"!!! Rate limit while fetching {contest_slug}, please try again.")
    return []


def fetch_contest_data(session, is_empty):
    contest_data = []
    contest_list = []

    if is_empty:
        print("  # Uploading FULL data #")
        print(f"  === Connecting to Leetcode contest (FULL MODE) ===")

        print("  --- Fetching contest list, please wait... ---")
        contest_list = get_full_contest_list(session)
    else:
        if is_valid_weekend():
            print("  # Uploading UPDATE data #")
            print("  === Connecting to Leetcode contest (UPDATE MODE) ===")

            print("  --- Fetching contest list, please wait... ---")
            contest_list = get_update_contest_list(session)
        else:
            print("  # Not a weekend or empty folder. Skipped Contest Information Load #\n")
            return []
        
    print(f"  --- Fetch completed: {len(contest_list)} contest_list retrieved ---")
    print("  --- Fetching contest data, please wait... ---")
    
    for idx, contest in enumerate(contest_list, start=1):
        titleSlug = contest.get("titleSlug")
        questions = get_detail_contest_data(session, titleSlug)

        contest_data.append(
            {
                "title": contest.get("title"),
                "titleSlug": contest.get("titleSlug"),
                "startTime": contest.get("startTime"),
                "questions": questions,
            }
        )

        if idx % 20 == 0:
            print(
                f"      Successfully retrieved detail for {len(contest_data)} contests..."
            )
    print(f"  --- Fetch completed: {len(contest_data)} contest_data retrieved ---")
    return contest_data


def process_rtb_contest_information(spark, dbutils, session):
    contest_data = []
    is_empty = is_empty_data(dbutils, path_contest)

    contest_data = fetch_contest_data(session, is_empty)
    if contest_data:
        merge_data_into_bronze(spark, contest_data, path_contest, key="titleSlug")

        print("  === Contest data writing completed ===\n")
    else:
        print("  === No valid data to write ===\n")
