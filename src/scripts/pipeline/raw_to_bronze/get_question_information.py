import requests
import time
from src.config import BRONZE_DIR
from src.scripts.pipeline.raw_to_bronze.utils import *

GRAPHQL_URL = "https://leetcode.com/graphql"
HEADERS = {
    "Content-Type": "application/json",
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)",
}
path_quest_infor = f"{BRONZE_DIR}quest_infor/"


def get_total_num_question():
    query = """
        query getProblems($categorySlug: String, $limit: Int, $skip: Int, $filters: QuestionListFilterInput) {
            problemsetQuestionList: questionList(
                categorySlug: $categorySlug
                limit: $limit
                skip: $skip
                filters: $filters
            ) 
            {
                total: totalNum
            }
        }
    """
    session = requests.Session()
    session.headers.update(HEADERS)

    try:
        variables = {
            "categorySlug": "",
            "skip": 0,
            "limit": 1,
            "filters": {},
        }
        payload = {"query": query, "variables": variables}
        response = session.post(GRAPHQL_URL, json=payload)
        response.raise_for_status()
        data = response.json()
        total_num = (
            data.get("data", {}).get("problemsetQuestionList", {}).get("total", -1)
        )
        return total_num
    except Exception as e:
        print(f"!!! Error while get total number question ")
        print(e)
        return -1


def fetch_question_information(mode="full"):
    query = """
        query getProblems($categorySlug: String, $limit: Int, $skip: Int, $filters: QuestionListFilterInput) {
            problemsetQuestionList: questionList(
                categorySlug: $categorySlug
                limit: $limit
                skip: $skip
                filters: $filters
            ) 
            {
                total: totalNum
                questions: data {
                    questionFrontendId
                    questionId
                    title
                    titleSlug
                    difficulty
                    categoryTitle
                }
            }
        }
    """
    quest_infor = []
    limit = 100
    attempt = 0
    max_retries = 3
    delay = 0.25
    total_question = 0 if mode == "full" else get_total_num_question()
    skip = 0 if mode == "full" else (total_question // 100) * 100

    if mode == "update" and total_question == -1:
        return []

    session = requests.Session()
    session.headers.update(HEADERS)

    print("  === Connecting to Leetcode question API ===")
    print("  --- Fetching data, please wait. This might take a while... ---")

    while True:
        try:
            variables = {
                "categorySlug": "",
                "skip": skip,
                "limit": limit,
                "filters": {},
            }
            payload = {"query": query, "variables": variables}
            response = session.post(GRAPHQL_URL, json=payload)

            if response.status_code == 429:
                print(f"Rate limited on page {skip}. Retrying in {delay}s...")
                time.sleep(delay)
                delay *= 2
                continue

            response.raise_for_status()
            data = response.json().get("data", {})

            questions = data.get("problemsetQuestionList", {}).get("questions", [])
            quest_infor.extend(questions)

            if len(quest_infor) % 50 == 0:
                print(f"      Successfully retrieved {len(quest_infor)} questions...")

            if questions:
                skip += limit
                time.sleep(delay)
            else:
                print(
                    f"  --- Fetch completed: {len(quest_infor)} questions retrieved ---"
                )
                return quest_infor
        except Exception as e:
            if attempt == max_retries - 1:
                print(f"!!! GraphQL API error while fetching page {skip}: {e}")
                return []
            time.sleep(delay)
            attempt += 1


def load_question_information(spark, dbutils):
    is_empty = is_empty_data(dbutils, path_quest_infor)

    if is_empty:
        print("  # Uploading Full data #")
        quest_infor = fetch_question_information(mode="full")
        if quest_infor:
            df_quest_infor = spark.createDataFrame(data=quest_infor)
            df_quest_infor.write.format("delta").mode("overwrite").save(path_quest_infor)
            print("  === Question data writing completed ===\n")
        else:
            print("  === No question data fetched. Skipped writing ===\n")
        print("  === Question data writing completed ===\n")
    else:
        if is_valid_weekend():
            print("  # Uploading Update data #")
            quest_infor = fetch_question_information(mode="update")
            if quest_infor:
                merge_data_into_bronze(spark, quest_infor, path_quest_infor, key="questionId")
                print("  === Question data writing completed ===\n")
            else:
                print("  === No question data fetched. Skipped writing ===\n")
        else:
            print("  # Not a weekend or empty folder. Skipped Question Load #\n")