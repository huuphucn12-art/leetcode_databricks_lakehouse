import requests
import json
from datetime import date
from src.config import BRONZE_DIR

path_quest_daily = f"{BRONZE_DIR}quest_daily"


def get_update_daily_question():
    url = "https://leetcode.com/graphql"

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

    headers = {"Content-Type": "application/json", "User-Agent": "Mozilla/5.0"}

    try:
        print("===== Connecting to LeetCode =====")
        response = requests.post(url, json=payload, headers=headers)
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

            print("Daily data received successfully")
            print(f"- questionId: {quest_daily["questionId"]}")
            print(f"- title: {quest_daily["title"]}")
            print(f"- date: {quest_daily["date"]}")

        else:
            print("The daily question does not exist")

        df = spark.createDataFrame(data=[quest_daily])
        df.write.format("delta").mode("append").partitionBy("year").save(
            path_quest_daily
        )
    except requests.exceptions.RequestException as e:
        print(f"API connection error: {e}")


def get_daily_question_yr_mo(year, month):
    url = "https://leetcode.com/graphql"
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
        response = requests.post(url=url, json=payload)
        response.raise_for_status()

        data = response.json()

        dailyCodingChallengeV2 = data["data"]["dailyCodingChallengeV2"]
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
        print(e)


def get_all_daily_question():
    try:
        print("=== Connecting to Leetcode Daily Challenge Question ===")
        print("--- Fetching data, please wait... ---")

        year = date.today().year
        data = []
        for yr in range(year - 1, year + 1):
            for mo in range(1, 13):
                quest_daily = get_daily_question_yr_mo(yr, mo)
                data.extend(quest_daily)

            print(f"Successfully retrieved {len(data)} daily challenge")
        print(f"--- Fetch completed: {len(data)} daily challenge retrieved ---")
        df = spark.createDataFrame(data=data)
        df.write.format("delta").mode("append").partitionBy("year").save(
            f"{BRONZE_DIR}quest_daily"
        )
        print("=== Daily challenge data writing completed ===")
    except Exception as e:
        print(e)


def main():
    is_empty = True if len(dbutils.fs.ls(f"{BRONZE_DIR}quest_daily")) == 1 else False
    if is_empty:
        print("# Uploading full daily data #\n")
        get_all_daily_question()
    else:
        print("# Uploading update daily data #\n")
        get_update_daily_question()


if __name__ == "__main__":
    main()
