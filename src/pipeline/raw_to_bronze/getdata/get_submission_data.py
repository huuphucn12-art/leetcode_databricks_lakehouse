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
    return True if gap <= 86400 else False


def download_update_user_submission():
    offset = 0
    current_wait = WAIT_TIME
    flag = True

    sub_infor = []
    sub_code = []

    print("=== Connecting to Leetcode User Submission ===")
    print("--- Fetching data, please wait... ---")
    while True:
        try:
            url = f"{REST_URL}?offset={offset}&limit={LIMIT}"
            response = requests.get(url, headers=HEADER)

            if response.status_code == 200:

                sub_code_data = {}
                sub_infor_data = {}
                data = response.json()
                submissions = data.get("submissions_dump", [])

                for sub in submissions:
                    timestamp = sub.get("timestamp")
                    if not is_valid_hour(timestamp):
                        flag = False
                        break

                    sub_code_data = {
                        "id": sub.get("id"),
                        "lang": sub.get("lang"),
                        "runtime": sub.get("runtime"),
                        "memory": sub.get("memory"),
                        "code": sub.get("code"),
                    }
                    sub_infor_data = {
                        "id": sub.get("id"),
                        "question_id": sub.get("question_id"),
                        "timestamp": sub.get("timestamp"),
                        "status_display": sub.get("status_display"),
                    }
                    sub_code.append(sub_code_data)
                    sub_infor.append(sub_infor_data)

                print(f"Successfully retrieved {len(sub_infor)} submissions")

                if not flag:
                    print(
                        f"--- Fetch completed: {len(sub_infor)} submissions retrieved ---"
                    )
                    return sub_infor, sub_code

                offset += LIMIT
                time.sleep(current_wait)
            elif response.status_code == 401:
                print("Your Leetcode_Cookie is expired or unauthorized !!!")
                print(
                    "Please update CSRFTOKEN, LEETCODE_SESSION in define_name.py file...."
                )
                break
            elif response.status_code == 429:
                current_wait += 0.5
                print(
                    f"Too many requests. Automatically increasing delay to {current_wait}s..."
                )
                time.sleep(current_wait)
            else:
                print(f"API connection error: Code {response.status_code}")
                break

        except Exception as e:
            print(f"!!! ERROR while getting all user submission")
            print(e)
            print(f"Retrying in {current_wait}s...")
            time.sleep(current_wait)
            break


def download_full_user_submission():
    offset = 0
    current_wait = WAIT_TIME

    sub_infor = []
    sub_code = []

    print("=== Connecting to Leetcode User Submission ===")
    print("--- Fetching data, please wait... ---")
    while True:
        try:
            url = f"{REST_URL}?offset={offset}&limit={LIMIT}"
            response = requests.get(url, headers=HEADER)

            if response.status_code == 200:

                sub_code_data = {}
                sub_infor_data = {}
                data = response.json()
                submissions = data.get("submissions_dump", [])

                for sub in submissions:
                    sub_code_data = {
                        "id": sub.get("id"),
                        "lang": sub.get("lang"),
                        "runtime": sub.get("runtime"),
                        "memory": sub.get("memory"),
                        "code": sub.get("code"),
                    }
                    sub_infor_data = {
                        "id": sub.get("id"),
                        "question_id": sub.get("question_id"),
                        "timestamp": sub.get("timestamp"),
                        "status_display": sub.get("status_display"),
                    }
                    sub_code.append(sub_code_data)
                    sub_infor.append(sub_infor_data)

                print(f"Successfully retrieved {len(sub_infor)} submissions")

                if not data.get("has_next"):
                    print(
                        f"--- Fetch completed: {len(sub_infor)} submissions retrieved ---"
                    )
                    return sub_infor, sub_code

                offset += LIMIT
                time.sleep(current_wait)
            elif response.status_code == 401:
                print("Your Leetcode_Cookie is expired or unauthorized !!!")
                print(
                    "Please update CSRFTOKEN, LEETCODE_SESSION in 'define_name.py' file...."
                )
                break
            elif response.status_code == 429:
                current_wait += 0.5
                print(
                    f"Too many requests. Automatically increasing delay to {current_wait}s..."
                )
                time.sleep(current_wait)
            else:
                print(f"API connection error: Code {response.status_code}")
                break

        except Exception as e:
            print(f"!!! ERROR while getting update user submission")
            print(e)
            print(f"Retrying in {current_wait}s...")
            time.sleep(current_wait)
            break


def load_submission_data(dbutils, spark):
    is_empty = True if len(dbutils.fs.ls(f"{BRONZE_DIR}sub_code/")) == 1 else False
    # sub_code = []
    # sub_infor = []
    # if is_empty:
    #     print("# Uploading full data #")
    #     sub_code = download_full_user_submission()
    # else:
    #     print("# Uploading update data #")
    #     sub_infor = download_update_user_submission()

    # if sub_code:
    #     df_sub_code = spark.createDataFrame(data=sub_code)
    #     df_sub_code.write.format("delta").mode("append").save(path_sub_code)
    # if sub_infor:
    #     df_sub_infor = spark.createDataFrame(data=sub_infor)
    #     df_sub_infor.write.format("delta").mode("append").save(path_sub_infor)
    # print("=== Submission data writing completed ===")
