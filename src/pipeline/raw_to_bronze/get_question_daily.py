import requests
import sys
from datetime import date
from src.config import BRONZE_DIR

path_quest_daily = f"{BRONZE_DIR}quest_daily"
GRAPHQL_URL = "https://leetcode.com/graphql"
HEADERS = {
    "Content-Type": "application/json",
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)",
}


def get_daily_question_yr_mo(session, year, month):
    query = """
        query getDailyChallengePast($year: Int!, $month: Int!) {
            dailyCodingChallengeV2(year: $year, month: $month) {
                challenges {
                    date
                    question {
                        questionId
                        title
                    }
                }
            }
        }
    """
    payload = {"query": query, "variables": {"year": year, "month": month}}

    quest_daily = []
    try:
        response = session.post(url=GRAPHQL_URL, json=payload, headers=HEADERS)
        response.raise_for_status()
        data = response.json()

        dailyCodingChallengeV2 = data.get("data", {}).get("dailyCodingChallengeV2")
        if not dailyCodingChallengeV2:
            return []

        challenges = dailyCodingChallengeV2.get("challenges", [])
        for chal in challenges:
            quest_daily_data = {
                "questionId": chal["question"]["questionId"],
                "title": chal["question"]["title"],
                "date": chal["date"],
                "year": int(chal["date"][:4]),
            }
            quest_daily.append(quest_daily_data)

        return quest_daily

    except Exception as e:
        print(f"Lỗi khi lấy dữ liệu tháng {month}/{year}: {e}")
        return []


def get_update_daily_question():
    graphql_query = """
    query questionOfToday {
        activeDailyCodingChallengeQuestion {
            date
            question {
                questionId
                title
                titleSlug
                difficulty
            }
        }
    }
    """
    payload = {"query": graphql_query, "variables": {}}

    try:
        print("  === Connecting to LeetCode ===")
        response = requests.post(GRAPHQL_URL, json=payload, headers=HEADERS)
        response.raise_for_status()

        data = response.json()
        daily_info = data.get("data", {}).get("activeDailyCodingChallengeQuestion")
        quest_daily = {}

        if daily_info:
            question = daily_info.get("question", {})
            quest_daily = {
                "questionId": question.get("questionId"),
                "title": question.get("title"),
                "date": daily_info.get("date"),
                "year": int(daily_info.get("date")[:4]),
            }
            print("      Daily data received successfully")
            print(f"      - questionId: {quest_daily['questionId']}")
            print(f"      - title: {quest_daily['title']}")
            print(f"      - date: {quest_daily['date']}")
            return [quest_daily]

        else:
            print("The daily question does not exist")
            return []

    except requests.exceptions.RequestException as e:
        print(f"API connection error: {e}")
        return []


def get_all_daily_question():
    try:
        print("  === Connecting to Leetcode Daily Challenge Question ===")
        print("  --- Fetching data, please wait... ---")

        today = date.today()
        current_year = today.year
        current_month = today.month

        data = []
        session = requests.Session()

        for yr in range(current_year - 1, current_year + 1):
            for mo in range(1, 13):
                if yr == current_year and mo > current_month:
                    break
                quest_daily = get_daily_question_yr_mo(session, yr, mo)
                data.extend(quest_daily)

            print(f"      Successfully retrieved daily challenges for year {yr}")

        print(f"  --- Fetch completed: {len(data)} daily challenges retrieved ---")
        return data

    except Exception as e:
        print(f"Errors: {e}")
        return []


def load_question_daily(spark, dbutils):
    is_empty = True
    try:
        files = dbutils.fs.ls(f"{BRONZE_DIR}quest_daily/")
        if len(files) > 1:
            is_empty = False
    except Exception as e:
        print(f"Error: {e}")
        return

    quest_daily = []
    if is_empty:
        print("  # Uploading full daily data #")
        quest_daily = get_all_daily_question()
    else:
        print("  # Uploading update daily data #")
        quest_daily = get_update_daily_question()

    if quest_daily:
        df = spark.createDataFrame(data=quest_daily)
        df.write.format("delta").mode("append").save(path_quest_daily)
        print("  === Daily challenge data writing completed ===\n")
    else:
        print("  === No data to write ===\n")
