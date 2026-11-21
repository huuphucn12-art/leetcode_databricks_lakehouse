import time
from src.utility.rtb_utils import *

GRAPHQL_URL = "https://leetcode.com/graphql"


def fetch_question_topic(session):
    query = """
        query getProblems($categorySlug: String, $limit: Int, $skip: Int, $filters: QuestionListFilterInput) {
            problemsetQuestionList: questionList(
                categorySlug: $categorySlug
                limit: $limit
                skip: $skip
                filters: $filters
            ) 
            {
                questions: data {
                    questionId
                    topicTags {
                        name
                    }
                }
            }
        }
    """
    limit = 100
    attempt = 0
    max_retries = 3
    skip = 0
    quest_topic_data = []

    while True:
        variables = {"categorySlug": "", "skip": skip, "limit": limit, "filters": {}}
        payload = {"query": query, "variables": variables}
        for attempt in range(4):
            try:
                response = session.post(GRAPHQL_URL, json=payload)
                response.raise_for_status()

                if response.status_code == 200:
                    data = response.json().get("data", {})
                    problemsetQuestionList = data.get("problemsetQuestionList", {})
                    questions = problemsetQuestionList.get("questions", [])

                    if questions:
                        quest_topic_data.extend(questions)
                        skip += limit
                        print(
                            f"      Successfully retrieved {len(quest_topic_data)} questions topic"
                        )
                        break
                    else:
                        return quest_topic_data

                elif response.status_code == 429:
                    if attempt == max_retries:
                        print(
                            f"!!! Rate limit while fetching {skip} questions_topic , please try again."
                        )
                        return []
                    print(
                        f"Too many requests. Please wait for 2s. Retry {attempt+1}/{max_retries}"
                    )
                    time.sleep(2)
                else:
                    print(f"API connection error: Code {response.status_code}")
                    return []

            except Exception as e:
                print("!!! Error while fetching question topic data")
                print(e)
                return []


def process_rtb_question_topic(spark, dbutils, session, path):
    print("  === Connecting to Leetcode question API ===")
    print("  --- Fetching data, please wait ---")

    if is_empty_data(dbutils, path) or is_valid_weekend():
        quest_topic_data = fetch_question_topic(session)

        if quest_topic_data:
            print(
                f"  --- Fetch completed: {len(quest_topic_data)} quest_infor retrieved ---"
            )
            try:
                df_quest_topic = spark.createDataFrame(data=quest_topic_data)
                df_quest_topic.write.format("delta").mode("overwrite").save(path)
                print("  === Question topic data writing completed ===\n")
            except:
                print("!!! Error while writing question topic data into bronze\n")
        else:
            print("  === No question topic data fetched. Skipped writing ===\n")
    else:
        print("  # Not a weekend or empty folder. Skipped Question topic Load #\n")
