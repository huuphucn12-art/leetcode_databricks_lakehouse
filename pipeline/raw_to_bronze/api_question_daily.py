import time
from datetime import date

from utils import *

GRAPHQL_URL = "https://leetcode.com/graphql"


def get_daily_question_yr_mo(session, logger, year, month):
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
    quest_daily = []
    max_retries = 3
    for attempt in range(4):
        try:
            response = session.post(url=GRAPHQL_URL, json=payload)
            response.raise_for_status()

            if response.status_code == 200:
                data = response.json()
                dailyCodingChallengeV2 = data.get("data", {}).get("dailyCodingChallengeV2",{})
                quest_daily = dailyCodingChallengeV2.get("challenges", [])
                return quest_daily

            elif response.status_code == 429:
                if attempt == max_retries:
                    logger.error(
                        f"Rate limit while fetching daily questions; retries exhausted: month={month}, year={year}",
                    )
                    return []
                logger.warning(
                    f"HTTP 429 while fetching daily questions; month={month}, year={year}, retry attempt={attempt + 1}/{max_retries}",
                )
                time.sleep(2)

            else:
                logger.error(
                    f"API connection error while fetching daily questions: month={month}, year={year}, http_status={response.status_code}",
                )
                return []

        except Exception as e:
            logger.exception(
                f"Exception while fetching daily questions: month={month}, year={year}, exception_type={type(e).__name__}, error={e}",
            )
            return []

        
def fetch_all_daily_question(session,logger):
    quest_daily_data = []
    years = set(YEARS)
    today = date.today()
    current_year = today.year
    current_month = today.month

    for yr in years:
        for mo in range(1, 13):
            if yr == current_year and mo > current_month:
                break
            quest_daily = get_daily_question_yr_mo(session,logger, yr, mo)
            if quest_daily:
                quest_daily_data.extend(quest_daily)
        print(f"      Successfully retrieved daily challenges for year {yr}")
    return quest_daily_data


def fetch_update_daily_question(session, logger):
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
    payload = {"query": query, "variables": {}}
    max_retries = 3
    for attempt in range(4):
        try:
            response = session.post(GRAPHQL_URL, json=payload)
            response.raise_for_status()

            if response.status_code == 200:
                data = response.json()
                daily_info = data.get("data", {}).get("activeDailyCodingChallengeQuestion",{})
                quest_daily = [daily_info]
                return quest_daily

            elif response.status_code == 429:
                if attempt == max_retries:
                    logger.error(
                        "Rate limit while fetching today's daily question; retries exhausted",
                    )
                    return []
                logger.warning(
                    f"HTTP 429 while fetching today's daily question; retry attempt={attempt + 1}/{max_retries}",
                )
                time.sleep(2)

            else:
                logger.error(
                    f"API connection error while fetching today's daily question: http_status={response.status_code}",
                )
                return []
        except Exception as e:
            logger.exception(
                f"Exception while fetching today's daily question: exception_type={type(e).__name__}, error={e}",
            )
            return []



def process_rtb_question_daily(spark, dbutils, logger, dataset_name, session, path):
    quest_daily_data = []

    logger.info(f"Starting dataset load: dataset={dataset_name}, path={path}")

    print(f"  === Fetching {dataset_name} data, please wait... ===")
    if is_empty_data(dbutils, path):
        print("   # Uploading FULL data #")
        quest_daily_data = fetch_all_daily_question(session,logger)
    else:
        print("   # Uploading UPDATE data #")
        quest_daily_data = fetch_update_daily_question(session,logger)
    print(f"  === Fetch completed: {len(quest_daily_data)} {dataset_name} retrieved ===")

    print(f"  === Merging {dataset_name} into bronze ===")
    merge_data_into_bronze(spark,logger, quest_daily_data, path, key="date")
    print("  === Merging Completed ===")

    logger.info(f"Summary: numOutputRows={get_num_ouput_rows(spark,path)}\n")
