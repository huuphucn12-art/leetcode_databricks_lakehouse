import sys
import requests
import json
from pathlib import Path

current_dir = Path.cwd().parent
if str(current_dir) not in sys.path:
    sys.path.append(str(current_dir))

from define_name import BRONZE_DIR

YEAR=2026

def get_daily_question(year, month):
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

    quest_daily=[]
    try:
        response=requests.post(url=url, json=payload)
        response.raise_for_status()
        
        data=response.json()

        dailyCodingChallengeV2=data["data"]["dailyCodingChallengeV2"]
        if not dailyCodingChallengeV2:
            return []

        challenges=dailyCodingChallengeV2.get("challenges",[])
        for chal in challenges:
            quest_daily_data={
                "questionId": chal["question"]["questionId"],
                "title": chal["question"]["title"],
                "date": chal["date"]
            }
            quest_daily.append(quest_daily_data)
        return quest_daily

    except Exception as e:
        print(e)
def main():
    datas=[]
    for month in range(1,13):
        quest_daily=get_daily_question(YEAR,month)
        datas.extend(quest_daily)

    df = spark.createDataFrame(data=datas)
    df.write.format("delta").mode("append").save(f"{BRONZE_DIR}quest_daily")
if __name__ =="__main__":
    main()
