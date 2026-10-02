import requests
from datetime import datetime, timezone
from src.config import BRONZE_DIR

WEEK_SECOND = 604800
path_contest_infor = f"{BRONZE_DIR}contest_infor"
path_contest_detail = f"{BRONZE_DIR}contest_detail"


def is_valid_weekend():
    now = datetime.now(timezone.utc)
    if now.isoweekday() == 7:
        return True
    else:
        return False


def is_valid_hour(timestamp):
    past = datetime.fromtimestamp(timestamp)
    now = datetime.now()
    gap = (now - past).total_seconds()
    return True if gap <= WEEK_SECOND else False


def get_the_number_of_pages():
    pageNo = 1
    url = "https://leetcode.com/graphql"

    graphql_query = """
    query pastContests($pageNo: Int) {
        pastContests(pageNo: $pageNo) {
            pageNum
        }
    }
    """
    payload = {
        "query": graphql_query,
        "variables": {
            "pageNo": pageNo,
        },
    }

    try:
        response = requests.post(url, json=payload)
        response.raise_for_status()

        data = response.json()
        return data["data"]["pastContests"]["pageNum"]
    except Exception as e:
        print(f"!!! Error while getting pageNum")
        print(e)


def get_update_contest_list():
    numPage = 1
    contest_list = []
    url = "https://leetcode.com/graphql"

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
    headers = {"Content-Type": "application/json", "User-Agent": "Mozilla/5.0"}

    print("=== Connecting to Leetcode contest ===")
    print("--- Fetching contest pageNo, please wait... ---")
    for pageNo in range(1, numPage + 1):

        payload = {
            "query": graphql_query,
            "variables": {
                "pageNo": pageNo,
            },
        }

        try:
            response = requests.post(url, json=payload, headers=headers)
            response.raise_for_status()
            data = response.json()

            for data in data["data"]["pastContests"]["data"]:
                if not is_valid_hour(data.get("startTime")):
                    break
                contest_list.append(data)

        except Exception as e:
            print(f"!!! Error while fetching contest data page")
            print(f"========== PageNo {pageNo} ==========")
            print(e)

    print(f"--- Fetch completed: {len(contest_list)} contest retrieved ---")
    return contest_list


def get_full_contest_list():
    numPage = get_the_number_of_pages()
    contest_list = []
    tick = 1
    url = "https://leetcode.com/graphql"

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
    headers = {"Content-Type": "application/json", "User-Agent": "Mozilla/5.0"}

    print("=== Connecting to Leetcode contest ===")
    print("--- Fetching contest pageNo, please wait... ---")
    for pageNo in range(1, numPage + 1):

        payload = {
            "query": graphql_query,
            "variables": {
                "pageNo": pageNo,
            },
        }

        try:
            response = requests.post(url, json=payload, headers=headers)
            response.raise_for_status()

            data = response.json()
            contest_list.extend(data["data"]["pastContests"]["data"])

            tick += 1
            if tick == 20:
                print(f"Successfully retrieved {len(contest_list)} contest")
                tick = 1

        except Exception as e:
            print(f"!!! Error while fetching contest data page")
            print(f"========== PageNo {pageNo} ==========")
            print(e)

    print(f"--- Fetch completed: {len(contest_list)} contest retrieved ---")
    return contest_list


def get_detail_contest_data(contest_slug):
    url = "https://leetcode.com/graphql"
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
    headers = {
        "Content-Type": "application/json",
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)",
    }

    try:
        response = requests.post(url, json=payload, headers=headers)
        response.raise_for_status()

        quest_contest = []
        data = response.json()
        datas = data["data"]["contest"]

        if not datas:
            print(f"!!! Contest {contest_slug} does not exist !!!")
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
        print(f"!!! Error while getting contest detail")
        print(e)


def main():
    tick = 1
    if len(dbutils.fs.ls(f"{BRONZE_DIR}contest_detail/")) == 1:
        print("# Uploading FULL data #\n")
        contest_list = get_full_contest_list()
    else:
        print("# Uploading UPDATE data #\n")
        contest_list = get_update_contest_list()

    contest_infor = []
    contest_detail = []
    print("===============================================")
    print("--- Fetching contest detail, please wait... ---")
    for contest in contest_list:

        questions = get_detail_contest_data(contest.get("titleSlug"))
        if not questions:
            continue

        contest_infor_data = {
            "title": contest.get("title"),
            "titleSlug": contest.get("titleSlug"),
            "startTime": contest.get("startTime"),
        }
        contest_detail_data = {
            "titleSlug": contest.get("titleSlug"),
            "questions": questions,
        }
        contest_infor.append(contest_infor_data)
        contest_detail.append(contest_detail_data)

        tick += 1
        if tick == 20:
            print(f"Successfully retrieved {len(contest_infor)} question contest")
            tick = 1
    print(f"--- Fetch completed: {len(contest_infor)} contest_detail retrieved ---")

    df_bronze_contest_infor = spark.createDataFrame(data=contest_infor)
    df_bronze_contest_detail = spark.createDataFrame(data=contest_detail)

    df_bronze_contest_infor.write.format("delta").mode("append").save(
        path_contest_infor
    )
    df_bronze_contest_detail.write.format("delta").mode("append").save(
        path_contest_detail
    )

    print(f"=== Contest data writing completed ===")


if __name__ == "__main__":
    if is_valid_weekend():
        main()
