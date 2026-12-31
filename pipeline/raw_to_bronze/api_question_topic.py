from .utils import load_full_data_into_bronze, post_with_retry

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
    quest_topic_data = []
    limit = 100
    skip = 0

    while True:
        variables = {"categorySlug": "", "skip": skip, "limit": limit, "filters": {}}
        data = post_with_retry(session, {"query": query, "variables": variables})
        questions = (data.get("problemsetQuestionList") or {}).get("questions") or []

        if not questions:
            if not quest_topic_data:
                raise RuntimeError("questionList returned no data")
            return quest_topic_data

        quest_topic_data.extend(questions)
        skip += limit
        print(f"      Successfully retrieved {len(quest_topic_data)} questions...")


def process_rtb_question_topic(path, logger, session, mode):
    logger.info(f"Starting question topic dataset load")

    print(f"  --- Fetching question topic data ---")
    data = fetch_question_topic(session, mode)
    print(f"  --- Fetch completed: {len(data)} question topic retrieved ---")

    print(f"  --- Loading question topic into bronze ---")
    load_full_data_into_bronze(data,path)

    logger.info(f"Loading process finished. Summary: numOutputRows={len(data)}\n")
