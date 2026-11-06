import time
from datetime import date
from src.utility.config import BRONZE_DIR, GRAPHQL_URL, YEARS
from src.utility.rtb_utils import *

path_bronze_quest_daily = f"{BRONZE_DIR}quest_daily"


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
    quest_daily = []
    max_retries = 3
    for attempt in range(4):
        try:
            response = session.post(url=GRAPHQL_URL, json=payload)
            response.raise_for_status()

            if response.status_code == 200:
                data = response.json()
                dailyCodingChallengeV2 = data.get("data", {}).get(
                    "dailyCodingChallengeV2"
                )
                challenges = dailyCodingChallengeV2.get("challenges", [])
                for chal in challenges:
                    quest_daily_data = {
                        "questionId": chal["question"]["questionId"],
                        "date": chal["date"],
                        "year": year,
                    }
                    quest_daily.append(quest_daily_data)
                return quest_daily

            elif response.status_code == 429:
                if attempt == max_retries:
                    print(f"!!! Rate limit while fetching daily question through month-year, please try again.")
                    return []
                print(f"Too many requests. Please wait for 2s.Retry {attempt+1}/{max_retries}")
                time.sleep(2)

            else:
                print(f"API connection error: Code {response.status_code}")
                return []

        except Exception as e:
            print(f"Error while fetching data {month}/{year}")
            print(e)
            return []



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
    payload = {"query": query, "variables": {}}
    max_retries = 3
    for attempt in range(4):
        try:
            response = session.post(GRAPHQL_URL, json=payload)
            response.raise_for_status()

            if response.status_code == 200:
                data = response.json()
                daily_info = data.get("data", {}).get("activeDailyCodingChallengeQuestion")

                if daily_info:
                    question = daily_info.get("question", {})
                    quest_daily = {
                        "questionId": question.get("questionId"),
                        "date": daily_info.get("date"),
                        "year": date.today().year,
                    }
                    print("      Successfully retrieved daily challenges today")
                    return [quest_daily]

                else:
                    print("The daily question does not exist")
                    return []

            elif response.status_code == 429:
                if attempt == max_retries:
                    print(f"!!! Rate limit while fetching today daily question, please try again.")
                    return []
                print(f"Too many requests. Please wait for 2s.Retry {attempt+1}/{max_retries}")
                time.sleep(2)

            else:
                print(f"API connection error: Code {response.status_code}")
                return []
        except Exception as e:
            print("!!! Error while fetching update question daily data")
            print(e)
            return []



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


def process_rtb_question_daily(spark, dbutils, session):
    print("  === Connecting to Leetcode Daily Challenge Question ===")
    print("  --- Fetching data, please wait... ---")

    if is_empty_data(dbutils, path_bronze_quest_daily):
        print("   # Uploading full daily data #")
        quest_daily_data = fetch_all_daily_question(session)
    else:
        print("   # Uploading update daily data #")
        quest_daily_data = fetch_update_daily_question(session)

    if quest_daily_data:
        print(f"  --- Fetch completed: {len(quest_daily_data)} question daily retrieved  ---")
        if merge_data_into_bronze(spark, quest_daily_data, path_bronze_quest_daily, key="questionId"):
            print("  === Daily challenge data writing completed ===\n")
        else:
            print("!!! Error while merging question daily data into bronze\n")
    else:
        print("  === No data to write ===\n")
