import time
from .utils import load_incremental_data_into_bronze

GRAPHQL_URL = "https://leetcode.com/graphql"


def get_total_num_question(session):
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
                problemsetQuestionList = data.get("data", {}).get(
                    "problemsetQuestionList", {}
                )
                total_num = problemsetQuestionList.get("total", -1)
                return total_num

            elif response.status_code == 429:
                if attempt == max_retries:
                    print(
                        "      !!! Rate limit while getting the number of questions; retries exhausted",
                    )
                    return -1
                print(
                    f"      !!! HTTP 429 while getting the number of questions; retry attempt={attempt + 1}/{max_retries}",
                )
                time.sleep(2)

            else:
                print(
                    f"      !!! API connection error while getting the number of questions: http_status={response.status_code}",
                )
                return -1

        except Exception as e:
            print(
                f"      !!! Exception while getting the number of questions: exception_type={type(e).__name__}, error={e}",
            )
            return -1


def fetch_question_information(session, mode="full"):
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
    total_question = 0 if mode == "full" else get_total_num_question(session)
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
                        print(
                            f"      Successfully retrieved {len(quest_infor)} questions..."
                        )
                        break
                    else:
                        return quest_infor

                elif response.status_code == 429:
                    if attempt == max_retries:
                        print(
                            f"      !!! Rate limit while fetching question information; retries exhausted: skip={skip}",
                        )
                        return []
                    print(
                        f"      !!! HTTP 429 while fetching question information; skip={skip}, retry attempt={attempt + 1}/{max_retries}",
                    )
                    time.sleep(2)

                else:
                    print(
                        f"      !!! API connection error while fetching question information: skip={skip}, http_status={response.status_code}",
                    )
                    return []

            except Exception as e:
                print(
                    f"      !!! Exception while fetching question information: skip={skip}, exception_type={type(e).__name__}, error={e}",
                )
                return []


def process_rtb_question_information(path, logger, session, mode):
    logger.info(f"Starting question_information dataset load")

    print(f"  --- Fetching question information data ---")
    data = fetch_question_information(session, mode)
    print(f"  --- Fetch completed: {len(data)} question retrieved ---")

    print(f"  --- Incrementally load question information into bronze ---")
    load_incremental_data_into_bronze(data, path)

    logger.info(f"Loading process finished. Summary: numOutputRows={len(data)}\n")
