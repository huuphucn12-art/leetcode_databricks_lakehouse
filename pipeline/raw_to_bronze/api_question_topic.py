import time

from utils import *

GRAPHQL_URL = "https://leetcode.com/graphql"


def fetch_question_topic(session, logger):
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
                        print(f"      Successfully retrieved {len(quest_topic_data)} questions topic")
                        break
                    else:
                        return quest_topic_data

                elif response.status_code == 429:
                    if attempt == max_retries:
                        logger.error(
                            f"Rate limit while fetching question topics; retries exhausted: skip={skip}",
                        )
                        return []
                    logger.warning(
                        f"HTTP 429 while fetching question topics; skip={skip}, retry attempt={attempt + 1}/{max_retries}",
                    )
                    time.sleep(2)
                else:
                    logger.error(
                        f"API connection error while fetching question topics: skip={skip}, http_status={response.status_code}",
                    )
                    return []

            except Exception as e:
                logger.exception(
                    f"Exception while fetching question topic data: skip={skip}, exception_type={type(e).__name__}, error={e}",
                )
                return []


def process_rtb_question_topic(spark, dbutils, logger, dataset_name, session, path):
    quest_topic_data = []

    logger.info(f"Starting dataset load: dataset={dataset_name}, path={path}")

    print(f"  === Fetching {dataset_name} data, please wait... ===")
    if is_empty_data(dbutils, path) or is_valid_weekend():
        quest_topic_data = fetch_question_topic(session, logger)
    else:
        print(f"  # Not a weekend or empty folder. Skipped {dataset_name} Load #")
    print(f"  === Fetch completed: {len(quest_topic_data)} {dataset_name} retrieved ===")

    print("  === Writing question topic data into bronze ===")
    writing_data_into_bronze(spark,logger,quest_topic_data,path)
    print("  === Writing Completed ===")

    logger.info(f"Summary: numOutputRows={get_num_ouput_rows(spark,path)}\n")
