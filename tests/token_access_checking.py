import os
import requests
from dotenv import load_dotenv,set_key,find_dotenv

REST_URL = "https://leetcode.com/api/submissions/"

def input_leetcode_cookie():
    env_path=find_dotenv()

    key_csrftoken = "CSRFTOKEN"
    key_csrftoken_value = input(f"ENTER {key_csrftoken} (q: exit): ").strip()
    if key_csrftoken_value=="q":
        return False
    set_key(dotenv_path=env_path, key_to_set=key_csrftoken, value_to_set=key_csrftoken_value)
    print(f"====== Successfull update {key_csrftoken} ======\n")

    key_session= "LEETCODE_SESSION"
    key_session_value= input(f"ENTER {key_session} (q: exit): ").strip()
    if key_session_value == "q":
        return False
    set_key(dotenv_path=env_path, key_to_set=key_session, value_to_set=key_session_value)
    print(f"====== Successfull update {key_session} ======\n")

    load_dotenv(dotenv_path=env_path, override=True)
    return True
def check_leet_token_session():
    offset=0
    limit=20

    print("===== Check Leetcode Cookie =====")
    while True:
        # Get key
        load_dotenv(find_dotenv())

        csrftoken = os.getenv("CSRFTOKEN")
        leetcode_session= os.getenv("LEETCODE_SESSION")

        leetcode_cookie = f"csrftoken={csrftoken}; LEETCODE_SESSION={leetcode_session}"
        header = {
            "Cookie": leetcode_cookie,
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
        }
        url = f"{REST_URL}?offset={offset}&limit={limit}"

        # Test
        try:
            response = requests.get(url, headers=header)
            if response.status_code==200:
                print("✅ The LeetCode access token is still valid\n")
                return  
            elif response.status_code==401:
                print("❌ [ERROR] 401 Client Error: Unauthorized for access rest_url")
                print("🔑 Your LeetCode session has expired or not valid. Please re-authenticate.\n")
                if not input_leetcode_cookie():
                    break
            else:
                response.raise_for_status()
        except Exception as e:
            print("❌ [ERROR]")
            print(f"{e}\n")
            if not input_leetcode_cookie():
                break
            

def main():
    check_leet_token_session()
main()