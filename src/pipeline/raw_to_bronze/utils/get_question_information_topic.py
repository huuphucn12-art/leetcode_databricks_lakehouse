import requests
from datetime import datetime, timezone
from src.config import BRONZE_DIR

REST_URL = "https://leetcode.com/api/problems/all/"
GRAPHQL_URL = "https://leetcode.com/graphql"

path_quest_infor = f"{BRONZE_DIR}quest_infor/"
path_quest_topic = f"{BRONZE_DIR}quest_topic/"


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
    tick = 1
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

        df_bronze_quest_infor.write.format("delta").mode("overwrite").save(
            path_quest_infor
        )
        df_bronze_quest_topic.write.format("delta").mode("overwrite").save(
            path_quest_topic
        )

        print(f"=== Question data writing completed ===")
    except Exception as e:
        print(f"!!! REST API error while getting all question")
        print(e)


if __name__ == "__main__":
    if is_valid_weekend():
        get_problem_rest_api()
