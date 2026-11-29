import time

from utils import *

GRAPHQL_URL = "https://leetcode.com/graphql"

def get_total_num_question(session,logger):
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
    variables = {
        "categorySlug": "",
        "skip": 0,
        "limit": 1,
        "filters": {},
    }
    payload = {"query": query, "variables": variables}
    max_retries = 3
    for attempt in range(4):
        try:
            response = session.post(GRAPHQL_URL, json=payload)
            response.raise_for_status()

            if response.status_code == 200:
                data = response.json()
                problemsetQuestionList = data.get("data", {}).get("problemsetQuestionList", {})
                total_num = problemsetQuestionList.get("total", -1)
                return total_num

            elif response.status_code == 429:
                if attempt == max_retries:
                    logger.error(
                        "Rate limit while getting the number of questions; retries exhausted",
                    )
                    return -1
                logger.warning(
                    f"HTTP 429 while getting the number of questions; retry attempt={attempt + 1}/{max_retries}",
                )
                time.sleep(2)

            else:
                logger.error(
                    f"API connection error while getting the number of questions: http_status={response.status_code}",
                )
                return -1
            
        except Exception as e:
            logger.exception(
                f"Exception while getting the number of questions: exception_type={type(e).__name__}, error={e}",
            )
            return -1

def fetch_question_information(session,logger, mode="full"):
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
    max_retries = 3
    total_question = 0 if mode == "full" else get_total_num_question(session,logger)
    skip = 0 if mode == "full" else total_question - 100

    if total_question == -1:
        return []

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
                        quest_infor.extend(questions)
                        skip += limit
                        print(f"      Successfully retrieved {len(quest_infor)} questions...")
                        break
                    else:
                        return quest_infor

                elif response.status_code == 429:
                    if attempt == max_retries:
                        logger.error(
                            f"Rate limit while fetching question information; retries exhausted: skip={skip}",
                        )
                        return []
                    logger.warning(
                        f"HTTP 429 while fetching question information; skip={skip}, retry attempt={attempt + 1}/{max_retries}",
                    )
                    time.sleep(2)

                else:
                    logger.error(
                        f"API connection error while fetching question information: skip={skip}, http_status={response.status_code}",
                    )
                    return []

            except Exception as e:
                logger.exception(
                    f"Exception while fetching question information: skip={skip}, exception_type={type(e).__name__}, error={e}",
                )
                return []


def process_rtb_question_information(spark, dbutils,logger,dataset_name, session, path):
    quest_infor_data = []

    logger.info(f"Starting dataset load: dataset={dataset_name}, path={path}")

    print(f"  === Fetching {dataset_name} data, please wait... ===")
    if is_empty_data(dbutils, path):
        print("   # Uploading Full data #")
        quest_infor_data = fetch_question_information(session,logger, mode="full")
    else:
        if is_valid_weekend():
            print("   # Uploading UPDATE data #")
            quest_infor_data = fetch_question_information(session,logger, mode="update")
        else:
            print(f"  # Not a weekend or empty folder. Skipped {dataset_name} Load #")
    print(f"  === Fetch completed: {len(quest_infor_data)} {dataset_name} retrieved ===")

    print(f"  === Merging {dataset_name} into bronze ===")
    merge_data_into_bronze(spark,logger, quest_infor_data, path, key="questionId")
    print("  === Merging Completed ===")

    logger.info(f"Summary: numOutputRows={get_num_ouput_rows(spark,path)}\n")
