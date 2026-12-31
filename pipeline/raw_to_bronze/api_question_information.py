from .utils import load_incremental_data_into_bronze, post_with_retry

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
    variables = {"categorySlug": "", "skip": 0, "limit": 1, "filters": {}}
    data = post_with_retry(session, {"query": query, "variables": variables})
    total = (data.get("problemsetQuestionList") or {}).get("total")
    if not total:
        raise RuntimeError("Could not get the number of questions")
    return total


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
    skip = 0 if mode == "full" else max(get_total_num_question(session) - 100, 0)

    while True:
        variables = {"categorySlug": "", "skip": skip, "limit": limit, "filters": {}}
        data = post_with_retry(session, {"query": query, "variables": variables})
        questions = (data.get("problemsetQuestionList") or {}).get("questions") or []

        if not questions:
            if not quest_infor:
                raise RuntimeError("questionList returned no data")
            return quest_infor

        quest_infor.extend(questions)
        skip += limit
        print(f"      Successfully retrieved {len(quest_infor)} questions...")

def process_rtb_question_information(path, logger, session, mode):
    logger.info(f"Starting question_information dataset load")

    print(f"  --- Fetching question information data ---")
    data = fetch_question_information(session, mode)
    print(f"  --- Fetch completed: {len(data)} question retrieved ---")

    print(f"  --- Incrementally load question information into bronze ---")
    load_incremental_data_into_bronze(data, path, key = "questionId")

    logger.info(f"Loading process finished. Summary: numOutputRows={len(data)}\n")
