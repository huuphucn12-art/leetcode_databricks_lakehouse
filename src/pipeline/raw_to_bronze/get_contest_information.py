import requests
from datetime import datetime, timezone
from src.config import BRONZE_DIR

WEEK_SECOND = 604800
path_contest_infor = f"{BRONZE_DIR}contest_infor"
path_contest_detail = f"{BRONZE_DIR}contest_detail"
GRAPHQL_URL = "https://leetcode.com/graphql"
HEADERS = {
    "Content-Type": "application/json",
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)",
}


def is_valid_weekend():
    now = datetime.now(timezone.utc)
    return now.isoweekday() == 7


def is_valid_week(timestamp):
    past = datetime.fromtimestamp(timestamp)
    now = datetime.now()
    gap = (now - past).total_seconds()
    return gap <= WEEK_SECOND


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
                duration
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
                if not is_valid_week(contest.get("startTime")):
                    break
                contest_list.append(contest)

        except Exception as e:
            print(f"!!! Error while fetching contest data page {pageNo}: {e}")

    print(f"  --- Fetch completed: {len(contest_list)} contest retrieved ---")
    return contest_list


def get_full_contest_list(session):
    numPage = get_the_number_of_pages(session)
    contest_list = []
    tick = 1

    graphql_query = """
    query pastContests($pageNo: Int) {
        pastContests(pageNo: $pageNo) {
            data {
                title
                titleSlug
                startTime
                duration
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

            if tick == 20:
                print(f"      Successfully retrieved {len(contest_list)} contests...")
                tick = 1
            else:
                tick += 1

        except Exception as e:
            print(f"!!! Error while fetching contest data page {pageNo}: {e}")

    print(f"  --- Fetch completed: {len(contest_list)} contest retrieved ---")
    return contest_list


def get_detail_contest_data(session, contest_slug):
    graphql_query = """
    query getContestInfo($contestSlug: String!) {
        contest(titleSlug: $contestSlug) {
            title
            titleSlug
            questions {
                questionId
                title
                titleSlug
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
                "titleSlug": quest.get("titleSlug"),
            }
            quest_contest.append(quest_contest_data)
        return quest_contest

    except Exception as e:
        print(f"!!! Error while getting contest detail for {contest_slug}: {e}")
        return []


def fetch_contest_data(session, contest_list):
    tick = 1
    contest_infor = []
    contest_detail = []

    print("  ===============================================")
    print("  --- Fetching contest detail, please wait... ---")

    for contest in contest_list:
        questions = get_detail_contest_data(session, contest.get("titleSlug"))
        if not questions:
            continue

        contest_infor.append(
            {
                "title": contest.get("title"),
                "titleSlug": contest.get("titleSlug"),
                "startTime": contest.get("startTime"),
            }
        )

        contest_detail.append(
            {
                "titleSlug": contest.get("titleSlug"),
                "questions": questions,
            }
        )

        if tick == 20:
            print(
                f"      Successfully retrieved detail for {len(contest_infor)} contests..."
            )
            tick = 1
        else:
            tick += 1

    print(f"  --- Fetch completed: {len(contest_infor)} contest_detail retrieved ---")
    return contest_infor, contest_detail


def load_contest_data(spark, dbutils):
    if not is_valid_weekend():
        print("  # Weekend detected. Starting Full Question Load #")
        is_empty = True
        try:
            files = dbutils.fs.ls(path_contest_infor)
            if len(files) > 1:
                is_empty = False
        except Exception as e:
            print(f"Error: {e}")
            return
        session = requests.Session()
        session.headers.update(HEADERS)

        if is_empty:
            print("  # Uploading FULL data #")
            contest_list = get_full_contest_list(session)
        else:
            print("  # Uploading UPDATE data #")
            contest_list = get_update_contest_list(session)

        contest_infor = []
        contest_detail = []

        if contest_list:
            contest_infor, contest_detail = fetch_contest_data(session, contest_list)

        if contest_infor and contest_detail:
            df_bronze_contest_infor = spark.createDataFrame(data=contest_infor)
            df_bronze_contest_detail = spark.createDataFrame(data=contest_detail)

            df_bronze_contest_infor.write.format("delta").mode("append").save(
                path_contest_infor
            )
            df_bronze_contest_detail.write.format("delta").mode("append").save(
                path_contest_detail
            )
            print("  === Contest data writing completed ===\n")
        else:
            print("  === No valid data to write ===\n")
    else:
        print("  # Not a weekend. Skipped Question Load #\n")
