from utility.times import is_valid_second_timestamp
from .utils import load_incremental_data_into_bronze, post_with_retry

def get_full_contest_list(session):
    query = """
        query allContests {
            allContests {
                title
                titleSlug
                startTime
            }
        }
    """
    data = post_with_retry(session, {"query": query, "variables": {}})
    contests = data.get("allContests")
    if not contests:
        raise RuntimeError("allContests returned no data")
    return contests


def get_update_contest_list(session):
    query = """
        query pastContests($pageNo: Int) {
            pastContests(pageNo: $pageNo) {
                data {
                    title
                    titleSlug
                    startTime
                }
            }
        }
    """
    data = post_with_retry(session, {"query": query, "variables": {"pageNo": 1}})
    contest_list = []
    for contest in (data.get("pastContests") or {}).get("data") or []:
        if not is_valid_second_timestamp(contest.get("startTime"), "WEEK"):
            break
        contest_list.append(contest)
    return contest_list


def get_detail_contest_data(session, contest_slug):
    query = """
        query getContestInfo($contestSlug: String!) {
            contest(titleSlug: $contestSlug) {
                questions {
                    questionId
                    credit
                }
            }
        }
    """
    payload = {"query": query, "variables": {"contestSlug": contest_slug}}
    data = post_with_retry(session, payload)
    return (data.get("contest") or {}).get("questions") or []


def fetch_contest(session,mode):
    if mode == "full":
        contest_list = get_full_contest_list(session)
    elif mode == "update":
        contest_list = get_update_contest_list(session)
    else:
        contest_list = []

    contest_data = []
    for idx, contest in enumerate(contest_list, start=1):
        titleSlug = contest.get("titleSlug")
        questions = get_detail_contest_data(session, titleSlug)

        contest_data.append(
            {
                "title": contest.get("title"),
                "titleSlug": contest.get("titleSlug"),
                "startTime": str(contest.get("startTime")),
                "questions": questions,
            }
        )
        if idx % 20 == 0:
            print(f"      Successfully retrieved detail for {len(contest_data)} contests...")
    return contest_data

def process_rtb_contest_information(path, logger, session, mode):
    logger.info(f"Starting contest dataset load")

    print(f"  --- Fetching contest data ---")
    data = fetch_contest(session, mode)
    print(f"  --- Fetch completed: {len(data)} contest retrieved ---")

    print(f"  --- Loading contest into bronze ---")
    load_incremental_data_into_bronze(data,path, key = "titleSlug")

    logger.info(f"Loading process finished. Summary: numOutputRows={len(data)}\n")
