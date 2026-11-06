import time
from src.utility.config import BRONZE_DIR, GRAPHQL_URL
from src.utility.rtb_utils import *

path_bronze_contest = f"{BRONZE_DIR}contest"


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
                print(f"  --- Fetch completed: {len(allContests)} contest retrieved ---")
                return allContests

            elif response.status_code == 429:
                if attempt == max_retries:
                    print(f"!!! Rate limit while fetching all contest data, please try again.")
                    return []
                print(f"Too many requests. Please wait for 2s. Retry {attempt+1}/{max_retries}")
                time.sleep(2)

            else:
                print(f"API connection error: Code {response.status_code}")
                return []
        except Exception as e:
            print(f"!!! Error while fetching all contest data")
            print(e)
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
                    print(f"!!! Rate limit while fetching all contest data, please try again.")
                    return []
                print(f"Too many requests. Please wait for 2s.Retry {attempt+1}/{max_retries}")
                time.sleep(2)

            else:
                print(f"API connection error: Code {response.status_code}")
                return []
        except Exception as e:
            print(f"!!! Error while fetching update contest data")
            print(e)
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
                contests = data.get("data", {}).get("contest")
                if not contests:
                    print(f"!!! Contest {contest_slug} does not exist !!!")
                    return []
                questions = contests.get("questions", [])
                return questions

            elif response.status_code == 429:
                if attempt == max_retries:
                    print(f"!!! Rate limit while fetching {contest_slug}, please try again.")
                    return []
                print(f"Too many requests. Please wait for 2s. Retry {attempt+1}/{max_retries}")
                time.sleep(2)

            else:
                print(f"API connection error: Code {response.status_code}")
                return []

        except Exception as e:
            print(f"!!! Error while getting contest detail for {contest_slug}")
            print(e)
            return []


def fetch_contest_data(session,contest_list):
    contest_data = []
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
            print(f"      Successfully retrieved detail for {len(contest_data)} contests...")
    return contest_data


def process_rtb_contest_information(spark, dbutils, session):
    print(f"  === Connecting to Leetcode contest ===")
    print("  --- Fetching contest list, please wait... ---")

    contest_data = []
    if is_empty_data(dbutils, path_bronze_contest):
        print("  # Uploading FULL data #")
        contest_list = get_full_contest_list(session)
    else:
        if is_valid_weekend():
            print("  # Uploading UPDATE data #")
            contest_list = get_update_contest_list(session)
        else:
            print("  # Not a weekend or empty folder. Skipped Contest Information Load #\n")
            return 
    print(f"  --- Fetch completed: {len(contest_list)} contest_list retrieved ---")

    print("  --- Fetching contest data, please wait... ---")
    contest_data = fetch_contest_data(session, contest_list)
    if contest_data:
        print(f"  --- Fetch completed: {len(contest_data)} contest_data retrieved ---")
        if merge_data_into_bronze(spark, contest_data, path_bronze_contest, key="titleSlug"):
            print("  === Contest data writing completed ===\n")
        else:
            print("!!! Error while merging contest data into bronze\n")
    else:
        print("  === No valid data to write ===\n")
