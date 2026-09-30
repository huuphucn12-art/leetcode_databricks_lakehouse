import os
import sys
import requests
from requests.exceptions import HTTPError, Timeout, RequestException

REST_URL = "https://leetcode.com/api/submissions/"


def check_leetcode_token_session():
    offset = 0
    limit = 20

    # Get key
    csrf_token = os.getenv("LEETCODE_CSRF_TOKEN")
    leetcode_session = os.getenv("LEETCODE_SESSION")
    print("====== Attempting to connect to Leetcode Session... ======")

    # Test
    if not all([csrf_token, leetcode_session]):
        print(
            "❌ Configuration Error: Missing CSRFTOKEN or LEETCODE_SESSION in Repository secrets"
        )
        return False

    leetcode_cookie = f"csrftoken={csrf_token}; LEETCODE_SESSION={leetcode_session}"
    header = {
        "Cookie": leetcode_cookie,
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
    }
    url = f"{REST_URL}?offset={offset}&limit={limit}"

    try:
        response = requests.get(url, headers=header)
        if response.status_code in (401, 403):
            print(
                f"❌ Authentication Error ({response.status_code}): Token expired or invalid. Please get your cookie from the browser and update in Repository secrets"
            )
            return False

        response.raise_for_status()

        data = response.json()
        submissions = data.get("submissions_dump", [])
        print("✅ Connection and authentication successful")
        print(f"📊 Validation result: Get {len(submissions)} submission code")
        if submissions:
            print("📝 Latest submission:")
            print(f"   - Title: {submissions[0].get('title')}")
            print(
                f"   - State: {submissions[0].get('status_display')} ({submissions[0].get('runtime')})"
            )
            print(f"   - Language: {submissions[0].get('lang')}\n")
        return True
    except Timeout:
        print("❌ Network Error: Connection timed out")
        return False
    except HTTPError as http_err:
        print(f"❌ HTTP Error occurred: {http_err}")
        return False    
    except RequestException as req_err:
        print(f"❌ System Error: {req_err}")
        return False    
    except Exception as generic_e:
        print(f"❌ Unexpected System Exception: {generic_e}")
        return False    



def main():
    if not check_leetcode_token_session():
        sys.exit(1)


if __name__ == "__main__":
    main()
