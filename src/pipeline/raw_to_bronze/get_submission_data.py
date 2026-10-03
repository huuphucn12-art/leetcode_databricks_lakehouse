import os
import requests
import time
from datetime import datetime
from src.config import BRONZE_DIR

CSRFTOKEN = os.getenv("LEETCODE_CSRF_TOKEN")
LEETCODE_SESSION = os.getenv("LEETCODE_SESSION")
REST_URL = "https://leetcode.com/api/submissions/"
LIMIT = 20
WAIT_TIME = 3.5
LEETCODE_COOKIE = f"csrftoken={CSRFTOKEN}; LEETCODE_SESSION={LEETCODE_SESSION}"
HEADER = {
    "Cookie": LEETCODE_COOKIE,
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
}

path_sub_infor = f"{BRONZE_DIR}sub_infor"
path_sub_code = f"{BRONZE_DIR}sub_code"


def is_valid_hour(timestamp):
    past = datetime.fromtimestamp(timestamp)
    now = datetime.now()
    gap = (now - past).total_seconds()
    return gap <= 86400


def fetch_leetcode_submissions(mode="full"):
    offset = 0
    current_wait = WAIT_TIME
    max_retries = 3 
    retry_count = 0
    
    sub_infor = []
    sub_code = []

    session = requests.Session()
    session.headers.update(HEADER)

    print(f"  === Connecting to Leetcode User Submission ({mode.upper()} MODE) ===")
    print("  --- Fetching data, please wait... ---")
    
    while True:
        try:
            url = f"{REST_URL}?offset={offset}&limit={LIMIT}"
            response = session.get(url)

            if response.status_code == 200:
                data = response.json()
                submissions = data.get("submissions_dump", [])
                
                if not submissions:
                    break

                stop_fetching = False

                for sub in submissions:
                    timestamp = sub.get("timestamp")
                    if mode == "update" and not is_valid_hour(timestamp):
                        stop_fetching = True
                        break

                    sub_code.append({
                        "id": sub.get("id"),
                        "lang": sub.get("lang"),
                        "runtime": sub.get("runtime"),
                        "memory": sub.get("memory"),
                        "code": sub.get("code"),
                    })
                    sub_infor.append({
                        "id": sub.get("id"),
                        "question_id": sub.get("question_id"),
                        "timestamp": sub.get("timestamp"),
                        "status_display": sub.get("status_display"),
                    })

                print(f"      Successfully retrieved {len(sub_infor)} submissions")

                if stop_fetching or not data.get("has_next"):
                    print(f"  --- Fetch completed: {len(sub_infor)} submissions retrieved ---")
                    return sub_infor, sub_code

                retry_count = 0 
                offset += LIMIT
                time.sleep(current_wait)

            elif response.status_code == 401:
                print("Your Leetcode_Cookie is expired or unauthorized !!!")
                print("Please update CSRFTOKEN, LEETCODE_SESSION in Repository secrets....")
                break
                
            elif response.status_code == 429:
                current_wait += 0.5
                print(f"Too many requests. Automatically increasing delay to {current_wait}s...")
                time.sleep(current_wait)

            else:
                print(f"API connection error: Code {response.status_code}")
                break

        except Exception as e:
            print(f"!!! ERROR while getting user submission: {e}")
            retry_count += 1
            if retry_count > max_retries:
                print("Max retries reached. Stopping extraction.")
                break
            print(f"Retrying ({retry_count}/{max_retries}) in {current_wait}s...")
            time.sleep(current_wait)
            continue

def load_submission_data(spark,dbutils):
    is_empty = True
    try:
        files = dbutils.fs.ls(f"{BRONZE_DIR}sub_code/")
        if len(files) > 1:
            is_empty = False
    except Exception as e:
        print(f"Error: {e}")
        is_empty = False

    sub_infor = []
    sub_code = []
    
    if is_empty:
        print("  # Uploading full data #")
        sub_infor, sub_code = fetch_leetcode_submissions(mode="full")
    else:
        print("  # Uploading update data #")
        sub_infor, sub_code = fetch_leetcode_submissions(mode="update")

    if sub_code and sub_infor:
        df_sub_code = spark.createDataFrame(data=sub_code)
        df_sub_code.write.format("delta").mode("append").save(path_sub_code)

        df_sub_infor = spark.createDataFrame(data=sub_infor)
        df_sub_infor.write.format("delta").mode("append").save(path_sub_infor)
        print("  === Submission data writing completed ===\n")
    else:
        print("  === No data to write ===\n")