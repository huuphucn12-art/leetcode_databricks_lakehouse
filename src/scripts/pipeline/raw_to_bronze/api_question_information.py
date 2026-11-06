import time
from src.utility.config import BRONZE_DIR, GRAPHQL_URL
from src.utility.rtb_utils import *

path_bronze_quest_infor = f"{BRONZE_DIR}quest_infor"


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
                    print(f"!!! Rate limit while getting the number of questions, please try again.")
                    return -1
                print(f"Too many requests. Please wait for 2s.Retry {attempt+1}/{max_retries}")
                time.sleep(2)

            else:
                print(f"API connection error: Code {response.status_code}")
                return -1
            
        except Exception as e:
            print(f"!!! Error while get total number question ")
            print(e)
            return -1

def fetch_question_information(session, mode="full"):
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
                        print(f"      Successfully retrieved {len(quest_infor)} questions...")
                        break
                    else:
                        return quest_infor

                elif response.status_code == 429:
                    if attempt == max_retries:
                        print(f"!!! Rate limit while fetching {skip} questions , please try again.")
                        return []
                    print(f"Too many requests. Please wait for 2s. Retry {attempt+1}/{max_retries}")
                    time.sleep(2)

                else:
                    print(f"API connection error: Code {response.status_code}")
                    return []

            except Exception as e:
                print("!!! Error while fetching question information data")
                print(e)
                return []


def process_rtb_question_information(spark, dbutils, session):
    print("  === Connecting to Leetcode question API ===")
    print("  --- Fetching data, please wait ---")

    quest_infor_data = []
    if is_empty_data(dbutils, path_bronze_quest_infor):
        print("   # Uploading Full data #")
        quest_infor_data = fetch_question_information(session, mode="full")
    else:
        if is_valid_weekend():
            print("   # Uploading Update data #")
            quest_infor_data = fetch_question_information(session, mode="update")
        else:
            print("  # Not a weekend or empty folder. Skipped Question Load #\n")
            return 

    if quest_infor_data:
        print(f"  --- Fetch completed: {len(quest_infor_data)} quest_infor retrieved ---")
        if merge_data_into_bronze(spark, quest_infor_data, path_bronze_quest_infor, key="questionId"):
            print("  === Question data writing completed ===\n")
        else:
            print("!!! Error while merging question information data into bronze\n")
    else:
        print("  === No data to write ===\n")
