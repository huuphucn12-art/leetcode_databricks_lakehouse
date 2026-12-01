import time

from utility.times import *
from utility.rtb_runner import RtbRunner

GRAPHQL_URL = "https://leetcode.com/graphql"


def fetch_question_topic(session, logger, mode):
    if mode == "none":
        return []
    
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


def process_rtb_question_topic(runner: RtbRunner):
    runner.logger.info(f"Starting dataset load: dataset={runner.dataset_name}, path={runner.bronze_storage_path}")

    print(f"  --- Fetching {runner.dataset_name} data ---")
    data = fetch_question_topic(runner.session, runner.logger, runner.get_fetching_type())
    print(f"  --- Fetch completed: {len(data)} {runner.dataset_name} retrieved ---")

    print(f"  --- Loading {runner.dataset_name} into bronze ---")
    status = runner.load_data_into_bronze(data,key="",mode="write")

    runner.logger.info(f"Summary: numOutputRows={runner.get_num_ouput_rows(status)}\n")
