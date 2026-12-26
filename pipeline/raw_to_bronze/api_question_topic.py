import time
from .utils import load_full_data_into_bronze

GRAPHQL_URL = "https://leetcode.com/graphql"


def fetch_question_topic(session, mode):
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
                        print(f"      !!! Rate limit while fetching question topics; retries exhausted: skip={skip}")
                        return []
                    print(
                        f"      !!! HTTP 429 while fetching question topics; skip={skip}, retry attempt={attempt + 1}/{max_retries}",
                    )
                    time.sleep(2)
                else:
                    print(
                        f"      !!! API connection error while fetching question topics: skip={skip}, http_status={response.status_code}",
                    )
                    return []

            except Exception as e:
                print(
                    f"      !!! Exception while fetching question topic data: skip={skip}, exception_type={type(e).__name__}, error={e}",
                )
                return []
            

def process_rtb_question_topic(path, logger, session, mode):
    logger.info(f"Starting question topic dataset load")

    print(f"  --- Fetching question topic data ---")
    data = fetch_question_topic(session, mode)
    print(f"  --- Fetch completed: {len(data)} question topic retrieved ---")

    print(f"  --- Loading question topic into bronze ---")
    load_full_data_into_bronze(data,path)

    logger.info(f"Loading process finished. Summary: numOutputRows={len(data)}\n")
