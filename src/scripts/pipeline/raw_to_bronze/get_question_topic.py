import requests
import time
from src.config import BRONZE_DIR
from src.scripts.pipeline.raw_to_bronze.utils import *

GRAPHQL_URL = "https://leetcode.com/graphql"
HEADERS = {
    "Content-Type": "application/json",
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)",
}
path_quest_topic = f"{BRONZE_DIR}quest_topic"


def fetch_question_topic():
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
                    questionId
                    topicTags {
                        name
                    }
                }
            }
        }
    """
    quest_topic = []
    limit = 100
    attempt = 0
    max_retries = 3
    delay = 0.25
    skip = 0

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
            quest_topic.extend(questions)

            if len(quest_topic) % 50 == 0:
                print(f"      Successfully retrieved {len(quest_topic)} questions...")

            if questions:
                skip += limit
                time.sleep(delay)
            else:
                print(
                    f"  --- Fetch completed: {len(quest_topic)} questions retrieved ---"
                )
                return quest_topic
        except Exception as e:
            if attempt == max_retries - 1:
                print(f"!!! GraphQL API error while fetching page {skip}: {e}")
                return []
            time.sleep(delay)
            attempt += 1


def load_question_topic(spark, dbutils):
    is_empty = is_empty_data(dbutils, path_quest_topic)

    if is_empty or is_valid_weekend():
        print("  # Uploading Full data #")
        quest_topic = fetch_question_topic()
        if quest_topic:
            df_quest_topic = spark.createDataFrame(data=quest_topic)
            df_quest_topic.write.format("delta").mode("overwrite").save(path_quest_topic)
            print("  === Question topic data writing completed ===\n")
        else:
            print("  === No question topic data fetched. Skipped writing ===\n")
    else:
        print("  # Not a weekend or empty folder. Skipped Question topic Load #\n")