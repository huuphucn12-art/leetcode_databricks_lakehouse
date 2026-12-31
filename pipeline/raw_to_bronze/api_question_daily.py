from datetime import date
from utility.times import YEARS
from .utils import load_incremental_data_into_bronze, post_with_retry

def get_daily_question_yr_mo(session, year, month):
    query = """
        query getDailyChallengePast($year: Int!, $month: Int!) {
            dailyCodingChallengeV2(year: $year, month: $month) {
                challenges {
                    date
                    question {
                        questionId
                    }
                }
            }
        }
    """
    payload = {"query": query, "variables": {"year": year, "month": month}}
    data = post_with_retry(session, payload)
    return (data.get("dailyCodingChallengeV2") or {}).get("challenges") or []


def fetch_all_daily_question(session):
    quest_daily_data = []
    years = set(YEARS)
    today = date.today()
    current_year = today.year
    current_month = today.month

    for yr in years:
        for mo in range(1, 13):
            if yr == current_year and mo > current_month:
                break
            quest_daily = get_daily_question_yr_mo(session, yr, mo)
            if quest_daily:
                quest_daily_data.extend(quest_daily)
        print(f"      Successfully retrieved daily challenges for year {yr}")
    return quest_daily_data


def fetch_update_daily_question(session):
    query = """
        query questionOfToday {
            activeDailyCodingChallengeQuestion {
                date
                question {
                    questionId
                }
            }
        }
    """
    data = post_with_retry(session, {"query": query, "variables": {}})
    daily = data.get("activeDailyCodingChallengeQuestion")
    if not daily:
        raise RuntimeError("Today's daily question returned no data")
    return [daily]


def fetch_daily_question_data(session, mode):
    quest_daily_data = []
    if mode == "full":
        quest_daily_data = fetch_all_daily_question(session)
    elif mode == "update":
        quest_daily_data = fetch_update_daily_question(session)
    return quest_daily_data



def process_rtb_daily_question(path, logger, session, mode):
    logger.info(f"Starting question_daily dataset load")

    print(f"  --- Fetching daily question data ---")
    data = fetch_daily_question_data(session, mode)
    print(f"  --- Fetch completed: {len(data)} daily question retrieved ---")

    print(f"  --- Loading daily question into bronze ---")
    load_incremental_data_into_bronze(data,path,key = "date")

    logger.info(f"Loading process finished. Summary: numOutputRows={len(data)}\n")
