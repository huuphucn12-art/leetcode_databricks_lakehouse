# Databricks notebook source
# MAGIC %md
# MAGIC ## Init
# MAGIC

# COMMAND ----------

# DBTITLE 1,Import define file
# MAGIC %reload_ext autoreload
# MAGIC %autoreload 2
# MAGIC import sys
# MAGIC from pathlib import Path
# MAGIC
# MAGIC current_dir = Path.cwd().parent
# MAGIC if str(current_dir) not in sys.path:
# MAGIC     sys.path.append(str(current_dir))

# COMMAND ----------

# DBTITLE 1,Submission Infor | Code
import requests
import time
from datetime import datetime
from config import BRONZE_DIR,CSRFTOKEN,LEETCODE_SESSION

REST_URL = "https://leetcode.com/api/submissions/"

LIMIT = 20
WAIT_TIME = 3.5
LEETCODE_COOKIE = f"csrftoken={CSRFTOKEN}; LEETCODE_SESSION={LEETCODE_SESSION}"
HEADER = {
    "Cookie": LEETCODE_COOKIE,
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
}

path_sub_infor=f"{BRONZE_DIR}sub_infor"
path_sub_code=f"{BRONZE_DIR}sub_code"

def is_valid_hour(timestamp):
    past = datetime.fromtimestamp(timestamp)
    now = datetime.now()
    gap = (now - past).total_seconds()
    return True if gap <= 86400 else False


def download_update_user_submission():
    offset = 0
    current_wait = WAIT_TIME
    flag=True

    sub_infor = []
    sub_code = []

    print("=== Connecting to Leetcode User Submission ===")
    print("--- Fetching data, please wait... ---")
    while True:
        try:
            url = f"{REST_URL}?offset={offset}&limit={LIMIT}"
            response = requests.get(url, headers=HEADER)

            if response.status_code == 200:

                sub_code_data = {}
                sub_infor_data = {}
                data = response.json()
                submissions = data.get("submissions_dump", [])

                for sub in submissions:
                    timestamp = sub.get("timestamp")
                    if not is_valid_hour(timestamp):
                        flag=False
                        break

                    sub_code_data = {
                        "id": sub.get("id"),
                        "lang": sub.get("lang"),
                        "runtime": sub.get("runtime"),
                        "memory": sub.get("memory"),
                        "code": sub.get("code"),
                    }
                    sub_infor_data = {
                        "id": sub.get("id"),
                        "question_id": sub.get("question_id"),
                        "timestamp": sub.get("timestamp"),
                        "status_display": sub.get("status_display"),
                    }
                    sub_code.append(sub_code_data)
                    sub_infor.append(sub_infor_data)

                print(f"Successfully retrieved {len(sub_infor)} submissions")

                if not flag:
                    print(f"--- Fetch completed: {len(sub_infor)} submissions retrieved ---")
                    if sub_infor:
                        df_sub_infor = spark.createDataFrame(data=sub_infor)
                        df_sub_infor.write.format("delta").mode("append").save(path_sub_infor)
                    if sub_code:
                        df_sub_code = spark.createDataFrame(data=sub_code)
                        df_sub_code.write.format("delta").mode("append").save(path_sub_code)
                    print("=== Submission data writing completed ===")
                    break

                offset += LIMIT
                time.sleep(current_wait)
            elif response.status_code == 401:
                print("Your Leetcode_Cookie is expired or unauthorized !!!")
                print("Please update CSRFTOKEN, LEETCODE_SESSION in define_name.py file....")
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
            print(f"!!! ERROR while getting all user submission")
            print(e)
            print(f"Retrying in {current_wait}s...")
            time.sleep(current_wait)
            break


def download_full_user_submission():
    offset = 0
    current_wait = WAIT_TIME

    sub_infor = []
    sub_code = []

    print("=== Connecting to Leetcode User Submission ===")
    print("--- Fetching data, please wait... ---")
    while True:
        try:
            url = f"{REST_URL}?offset={offset}&limit={LIMIT}"
            response = requests.get(url, headers=HEADER)

            if response.status_code == 200:

                sub_code_data = {}
                sub_infor_data = {}
                data = response.json()
                submissions = data.get("submissions_dump", [])

                for sub in submissions:
                    sub_code_data = {
                        "id": sub.get("id"),
                        "lang": sub.get("lang"),
                        "runtime": sub.get("runtime"),
                        "memory": sub.get("memory"),
                        "code": sub.get("code"),
                    }
                    sub_infor_data = {
                        "id": sub.get("id"),
                        "question_id": sub.get("question_id"),
                        "timestamp": sub.get("timestamp"),
                        "status_display": sub.get("status_display"),
                    }
                    sub_code.append(sub_code_data)
                    sub_infor.append(sub_infor_data)

                print(f"Successfully retrieved {len(sub_infor)} submissions")

                if not data.get("has_next"):
                    print(f"--- Fetch completed: {len(sub_infor)} submissions retrieved ---")

                    df_sub_code = spark.createDataFrame(data=sub_code)
                    df_sub_infor = spark.createDataFrame(data=sub_infor)

                    df_sub_code.write.format("delta").mode("append").save(path_sub_code)
                    df_sub_infor.write.format("delta").mode("append").save(path_sub_infor)
                    print("=== Submission data writing completed ===")
                    break

                offset += LIMIT
                time.sleep(current_wait)
            elif response.status_code == 401:
                print("Your Leetcode_Cookie is expired or unauthorized !!!")
                print("Please update CSRFTOKEN, LEETCODE_SESSION in 'define_name.py' file....")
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
            print(f"!!! ERROR while getting update user submission")
            print(e)
            print(f"Retrying in {current_wait}s...")
            time.sleep(current_wait)
            break


def main():
    is_empty= True if len(dbutils.fs.ls(f"{BRONZE_DIR}sub_code/"))==1 else False
    if is_empty:
        print("# Uploading full data #")
        download_full_user_submission()
    else:
        print("# Uploading update data #")
        download_update_user_submission()


if __name__ == "__main__":
    main()


# COMMAND ----------

# DBTITLE 1,Question Daily
import requests
import json
from datetime import date
from config import BRONZE_DIR

path_quest_daily=f"{BRONZE_DIR}quest_daily"

def get_update_daily_question():
    url = "https://leetcode.com/graphql"

    graphql_query = """
    query questionOfToday {
        activeDailyCodingChallengeQuestion {
            date
            question {
                questionId
                title
                titleSlug
                difficulty
            }
        }
    }
    """

    payload = {"query": graphql_query, "variables": {}}

    headers = {"Content-Type": "application/json", "User-Agent": "Mozilla/5.0"}

    try:
        print("===== Connecting to LeetCode =====")
        response = requests.post(url, json=payload, headers=headers)
        response.raise_for_status()

        data = response.json()
        daily_info = data.get("data", {}).get("activeDailyCodingChallengeQuestion")
        quest_daily = {}

        if daily_info:
            question = daily_info.get("question", {})
            quest_daily = {
                "questionId": question.get("questionId"),
                "title": question.get("title"),
                "date": daily_info.get("date"),
                "year": int(daily_info.get("date")[:4])
            }

            print("Daily data received successfully")
            print(f"- questionId: {quest_daily["questionId"]}")
            print(f"- title: {quest_daily["title"]}")
            print(f"- date: {quest_daily["date"]}")

        else:
            print("The daily question does not exist")

        df = spark.createDataFrame(data=[quest_daily])
        df.write.format("delta").mode("append")\
            .partitionBy("year")\
            .save(path_quest_daily)
    except requests.exceptions.RequestException as e:
        print(f"API connection error: {e}")

def get_daily_question_yr_mo(year,month):
    url = "https://leetcode.com/graphql"
    query = """
        query getDailyChallengePast($year: Int!, $month: Int!) {
                dailyCodingChallengeV2(year: $year, month: $month) {
                    challenges {
                        date
                        question {
                            questionId
                            title
                        }
                    }
                }
            }
    """

    payload = {"query": query, "variables": {"year": year, "month": month}}

    quest_daily=[]
    try:
        response=requests.post(url=url, json=payload)
        response.raise_for_status()
        
        data=response.json()

        dailyCodingChallengeV2=data["data"]["dailyCodingChallengeV2"]
        if not dailyCodingChallengeV2:
            return []

        challenges=dailyCodingChallengeV2.get("challenges",[])
        for chal in challenges:
            quest_daily_data={
                "questionId": chal["question"]["questionId"],
                "title": chal["question"]["title"],
                "date": chal["date"],
                "year": int(chal["date"][:4])
            }
            quest_daily.append(quest_daily_data)
        return quest_daily

    except Exception as e:
        print(e)
def get_all_daily_question():
    try:
        print("=== Connecting to Leetcode Daily Challenge Question ===")
        print("--- Fetching data, please wait... ---")

        year=date.today().year
        data=[]
        for yr in range(year-1,year+1):
            for mo in range(1,13):
                quest_daily=get_daily_question_yr_mo(yr,mo)
                data.extend(quest_daily)

            print(f"Successfully retrieved {len(data)} daily challenge")
        print(f"--- Fetch completed: {len(data)} daily challenge retrieved ---")
        df = spark.createDataFrame(data=data)
        df.write.format("delta").mode("append")\
            .partitionBy("year")\
            .save(f"{BRONZE_DIR}quest_daily")
        print("=== Daily challenge data writing completed ===")
    except Exception as e:
        print(e)
def main():
    is_empty = True if len(dbutils.fs.ls(f"{BRONZE_DIR}quest_daily"))==1 else False 
    # if is_empty:
    #     print("# Uploading full daily data #\n")
    #     get_all_daily_question()
    # else:
    #     print("# Uploading update daily data #\n")
    #     get_update_daily_question()
    get_all_daily_question()

if __name__ == "__main__":
    main()

# COMMAND ----------

# DBTITLE 1,Question Infor | Topic
import requests
from datetime import datetime,timezone
from config import BRONZE_DIR

REST_URL = "https://leetcode.com/api/problems/all/"
GRAPHQL_URL = "https://leetcode.com/graphql"

path_quest_infor=f"{BRONZE_DIR}quest_infor/"
path_quest_topic=f"{BRONZE_DIR}quest_topic/"

def is_valid_weekend():
    now = datetime.now(timezone.utc)
    if now.isoweekday() == 7:
        return True
    else:
        return False

def get_problem_graphql_api(title_slug):

    query = """
    query getProblemTags($titleSlug: String!) {
        question(titleSlug: $titleSlug) {
            questionId
            questionFrontendId
            title
            titleSlug
            isPaidOnly
            difficulty
            likes
            dislikes
            categoryTitle
            topicTags {
                name
            }
        }
    }
    """
    variables = {"titleSlug": title_slug}
    payload = {"query": query, "variables": variables}

    try:
        response = requests.post(GRAPHQL_URL, json=payload)
        response.raise_for_status()

        data = response.json()
        if not data["data"].get("question"):
            return {}, {}

        quest = data["data"]["question"]
        quest_topic_data = {
            "questionId": quest.get("questionId"),
            "topicTags": [topic["name"] for topic in quest["topicTags"]],
        }
        quest_infor_data = {
            "questionId": quest.get("questionId"),
            "questionFrontendId": quest.get("questionFrontendId"),
            "title": quest.get("title"),
            "titleSlug": quest.get("titleSlug"),
            "categoryTile": quest.get("categoryTitle"),
            "difficulty": quest.get("difficulty"),
            "isPaidOnly": quest.get("isPaidOnly"),
            "likes": quest.get("likes"),
            "dislikes": quest.get("dislikes"),
        }

        return quest_infor_data, quest_topic_data

    except Exception as e:
        print(f"!!! GraphQL API error while fetching question_title_slug {title_slug}")
        print(e)


def get_problem_rest_api():
    tick=1
    url = f"{REST_URL}"

    quest_infor = []
    quest_topic = []

    print("=== Connecting to Leetcode question ===")
    try:
        response = requests.get(url)
        response.raise_for_status()

        print("--- Fetching data, please wait... ---")
        data = response.json()
        stat_status_pairs = data.get("stat_status_pairs", [])
        for data in stat_status_pairs:
            question_info = data.get("stat")
            title_slug = question_info.get("question__title_slug")

            quest_infor_data, quest_topic_data = get_problem_graphql_api(title_slug)

            if not quest_infor_data or not quest_topic_data:
                print(f"Error while getting question_title_slug: {title_slug}")
                continue

            quest_infor_data["total_ac"] = question_info.get("total_acs")
            quest_infor_data["total_submitted"] = question_info.get("total_submitted")

            quest_infor.append(quest_infor_data)
            quest_topic.append(quest_topic_data)

            if tick == 20:
                print(f"Successfully retrieved {len(quest_infor)} question")
                tick = 1
            else:
                tick += 1

        print(f"--- Fetch completed: {len(quest_infor)} questions retrieved ---")

        df_bronze_quest_infor = spark.createDataFrame(data=quest_infor)
        df_bronze_quest_topic = spark.createDataFrame(data=quest_topic)

        df_bronze_quest_infor.write.format("delta").mode("overwrite").save(path_quest_infor)
        df_bronze_quest_topic.write.format("delta").mode("overwrite").save(path_quest_topic)

        print(f"=== Question data writing completed ===")
    except Exception as e:
        print(f"!!! REST API error while getting all question")
        print(e)


if __name__ == "__main__":
    if is_valid_weekend():
        get_problem_rest_api()


# COMMAND ----------

# DBTITLE 1,Contest Infor | Detail
import requests
from datetime import datetime,timezone
from config import BRONZE_DIR

WEEK_SECOND = 604800
path_contest_infor=f"{BRONZE_DIR}contest_infor"
path_contest_detail= f"{BRONZE_DIR}contest_detail"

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
    tick=1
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

            tick+=1
            if tick==20:
                print(f"Successfully retrieved {len(contest_list)} contest")
                tick=1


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
    payload = {"query": graphql_query, 
               "variables": {
                   "contestSlug": contest_slug}
    }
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
        
        questions = datas.get("questions",[])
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
    tick=1
    if len(dbutils.fs.ls(f"{BRONZE_DIR}contest_detail/"))==1:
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

        questions=get_detail_contest_data(contest.get("titleSlug"))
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

        tick+=1
        if tick==20:
            print(f"Successfully retrieved {len(contest_infor)} question contest")
            tick=1
    print(f"--- Fetch completed: {len(contest_infor)} contest_detail retrieved ---")

    df_bronze_contest_infor = spark.createDataFrame(data=contest_infor)
    df_bronze_contest_detail = spark.createDataFrame(data=contest_detail)

    df_bronze_contest_infor.write.format("delta").mode("append").save(path_contest_infor)
    df_bronze_contest_detail.write.format("delta").mode("append").save(path_contest_detail)

    print(f"=== Contest data writing completed ===")

if __name__ == "__main__":
    if is_valid_weekend():
        main()
