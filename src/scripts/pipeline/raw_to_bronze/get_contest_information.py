import requests
from src.config import BRONZE_DIR
from src.scripts.pipeline.raw_to_bronze.utils import *

path_contest = f"{BRONZE_DIR}contest"

GRAPHQL_URL = "https://leetcode.com/graphql"
HEADERS = {
    "Content-Type": "application/json",
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)",
}


def get_the_number_of_pages(session):
    graphql_query = """
    query pastContests($pageNo: Int) {
        pastContests(pageNo: $pageNo) {
            pageNum
        }
    }
    """
    payload = {"query": graphql_query, "variables": {"pageNo": 1}}

    try:
        response = session.post(GRAPHQL_URL, json=payload)
        response.raise_for_status()
        data = response.json()
        return data.get("data", {}).get("pastContests", {}).get("pageNum", 1)
    except Exception as e:
        print(f"!!! Error while getting pageNum: {e}")
        return 1


def get_update_contest_list(session):
    numPage = 1
    contest_list = []

    graphql_query = """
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

    print("  === Connecting to Leetcode contest (UPDATE MODE) ===")
    print("  --- Fetching contest pageNo, please wait... ---")

    for pageNo in range(1, numPage + 1):
        payload = {"query": graphql_query, "variables": {"pageNo": pageNo}}

        try:
            response = session.post(GRAPHQL_URL, json=payload)
            response.raise_for_status()
            data = response.json()

            contests_data = data.get("data", {}).get("pastContests", {}).get("data", [])
            for contest in contests_data:
                if not is_valid_second_timestamp(timestamp=contest.get("startTime"), mode="WEEK"):
                    break
                contest_list.append(contest)

        except Exception as e:
            print(f"!!! Error while fetching contest data page {pageNo}: {e}")

    print(f"  --- Fetch completed: {len(contest_list)} contest retrieved ---")
    return contest_list


def get_full_contest_list(session):
    contest_list = []
    numPage = get_the_number_of_pages(session)
    graphql_query = """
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

    print(f"  === Connecting to Leetcode contest (FULL MODE) ===")
    print("  --- Fetching contest pageNo, please wait... ---")

    for pageNo in range(1, numPage + 1):
        payload = {"query": graphql_query, "variables": {"pageNo": pageNo}}

        try:
            response = session.post(GRAPHQL_URL, json=payload)
            response.raise_for_status()
            data = response.json()

            contests_data = data.get("data", {}).get("pastContests", {}).get("data", [])
            contest_list.extend(contests_data)

            if pageNo % 20 == 0:
                print(f"      Successfully retrieved {len(contest_list)} contests...")
        except Exception as e:
            print(f"!!! Error while fetching contest data page {pageNo}: {e}")

    print(f"  --- Fetch completed: {len(contest_list)} contest retrieved ---")
    return contest_list


def get_detail_contest_data(session, contest_slug):
    graphql_query = """
    query getContestInfo($contestSlug: String!) {
        contest(titleSlug: $contestSlug) {
            questions {
                questionId
                credit
            }
        }
    }
    """
    payload = {"query": graphql_query, "variables": {"contestSlug": contest_slug}}

    try:
        response = session.post(GRAPHQL_URL, json=payload)
        response.raise_for_status()

        quest_contest = []
        data = response.json()

        datas = data.get("data", {}).get("contest")

        if not datas:
            print(f"!!! Contest {contest_slug} does not exist or has no data !!!")
            return []

        questions = datas.get("questions", [])
        for quest in questions:
            quest_contest_data = {
                "question_id": quest.get("questionId"),
                "credit": quest.get("credit"),
            }
            quest_contest.append(quest_contest_data)
        return quest_contest

    except Exception as e:
        print(f"!!! Error while getting contest detail for {contest_slug}: {e}")
        return []


def fetch_contest_data(session, contest_list):
    contest_infor = []

    print("  ===============================================")
    print("  --- Fetching contest detail, please wait... ---")

    for idx, contest in enumerate(contest_list, start=1):
        questions = get_detail_contest_data(session, contest.get("titleSlug"))
        if not questions:
            continue

        contest_infor.append(
            {
                "title": contest.get("title"),
                "titleSlug": contest.get("titleSlug"),
                "startTime": contest.get("startTime"),
                "questions": questions,
            }
        )

        if idx % 20 == 0:
            print(f"      Successfully retrieved detail for {len(contest_infor)} contests...")

    print(f"  --- Fetch completed: {len(contest_infor)} contest_detail retrieved ---")
    return contest_infor


def load_contest_data(spark, dbutils):
    contest_infor = []
    contest_list = []
    session = requests.Session()
    session.headers.update(HEADERS)
    is_empty = is_empty_data(dbutils, path_contest)

    if is_empty:
        print("  # Uploading FULL data #")
        contest_list = get_full_contest_list(session)
    else:
        if is_valid_weekend():
            print("  # Uploading UPDATE data #")
            contest_list = get_update_contest_list(session)
        else:
            print("  # Not a weekend or empty folder. Skipped Contest Information Load #\n")
            return

    contest_infor = fetch_contest_data(session, contest_list)
    if contest_infor:
        df_contest = spark.createDataFrame(data=contest_infor)
        merge_data_into_bronze(spark, df_contest, path_contest, key="titleSlug")

        print("  === Contest data writing completed ===\n")
    else:
        print("  === No valid data to write ===\n")
