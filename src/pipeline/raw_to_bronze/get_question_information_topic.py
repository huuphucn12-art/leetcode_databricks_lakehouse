import requests
import time
from datetime import datetime, timezone
from src.config import BRONZE_DIR

REST_URL = "https://leetcode.com/api/problems/all/"
GRAPHQL_URL = "https://leetcode.com/graphql"

path_quest_infor = f"{BRONZE_DIR}quest_infor/"
path_quest_topic = f"{BRONZE_DIR}quest_topic/"

HEADERS = {
    "Content-Type": "application/json",
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)",
}


def is_valid_weekend():
    now = datetime.now(timezone.utc)
    return now.isoweekday() == 7


def get_problem_graphql_api(session, title_slug):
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
    payload = {"query": query, "variables": {"titleSlug": title_slug}}

    max_retries = 3
    delay = 1.0

    for attempt in range(max_retries):
        try:
            response = session.post(GRAPHQL_URL, json=payload)

            if response.status_code == 429:
                print(f"Rate limited on {title_slug}. Retrying in {delay}s...")
                time.sleep(delay)
                delay *= 2
                continue

            response.raise_for_status()
            data = response.json()

            quest = data.get("data", {}).get("question")
            if not quest:
                return {}, {}

            topic_tags = quest.get("topicTags")
            quest_topic_data = {
                "questionId": quest.get("questionId"),
                "topicTags": [
                    topic.get("name") for topic in topic_tags if topic.get("name")
                ],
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
            if attempt == max_retries - 1:
                print(f"!!! GraphQL API error while fetching {title_slug}: {e}")
                return {}, {}
            time.sleep(delay)


def get_problem_rest_api():
    url = f"{REST_URL}"
    quest_infor = []
    quest_topic = []

    session = requests.Session()
    session.headers.update(HEADERS)

    print("  === Connecting to Leetcode question API ===")
    try:
        response = session.get(url)
        response.raise_for_status()

        print("  --- Fetching data, please wait. This might take a while... ---")
        data = response.json()
        stat_status_pairs = data.get("stat_status_pairs", [])

        for idx, problem in enumerate(stat_status_pairs, start=1):
            question_info = problem.get("stat", {})
            title_slug = question_info.get("question__title_slug")

            if not title_slug:
                continue

            quest_infor_data, quest_topic_data = get_problem_graphql_api(
                session, title_slug
            )

            if not quest_infor_data or not quest_topic_data:
                print(f"Skipping {title_slug} due to missing data.")
                continue

            quest_infor_data["total_ac"] = question_info.get("total_acs")
            quest_infor_data["total_submitted"] = question_info.get("total_submitted")

            quest_infor.append(quest_infor_data)
            quest_topic.append(quest_topic_data)

            if idx % 50 == 0:
                print(f"      Successfully retrieved {idx} questions...")

        print(f"  --- Fetch completed: {len(quest_infor)} questions retrieved ---")
        return quest_infor, quest_topic

    except Exception as e:
        print(f"!!! REST API error while getting all questions: {e}")
        return [], []


def load_question_information_topic(spark):
    if is_valid_weekend():
        print("  # Weekend detected. Starting Full Question Load #")
        quest_infor, quest_topic = get_problem_rest_api()

        if quest_infor and quest_topic:
            df_bronze_quest_infor = spark.createDataFrame(data=quest_infor)
            df_bronze_quest_topic = spark.createDataFrame(data=quest_topic)

            df_bronze_quest_infor.write.format("delta").mode("overwrite").save(
                path_quest_infor
            )
            df_bronze_quest_topic.write.format("delta").mode("overwrite").save(
                path_quest_topic
            )

            print("  === Question data writing completed ===\n")
        else:
            print("  === No question data fetched. Skipped writing ===\n")
    else:
        print("  # Not a weekend. Skipped Question Load #\n")
