import os
import requests
from databricks import sql
from dotenv import load_dotenv, find_dotenv
from requests.exceptions import HTTPError, Timeout, RequestException
from databricks.sql.exc import Error, OperationalError, InterfaceError

REST_URL = "https://leetcode.com/api/submissions/"
load_dotenv(find_dotenv(), override=True)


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
            "❌ Configuration Error: Missing CSRFTOKEN or LEETCODE_SESSION in the .env file."
        )
        return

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
                f"❌ Authentication Error ({response.status_code}): Token expired or invalid. Please get your cookie from the browser and update in .env file"
            )
            return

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
    except Timeout:
        print("❌ Network Error: Connection timed out")
    except HTTPError as http_err:
        print(f"❌ HTTP Error occurred: {http_err}")
    except RequestException as req_err:
        print(f"❌ System Error: {req_err}")
    except Exception as generic_e:
        print(f"❌ Unexpected System Exception: {generic_e}")


def check_databricks_compute_access():
    # Get key
    server_hostname = os.getenv("DATABRICKS_SERVER_HOSTNAME")
    http_path = os.getenv("DATABRICKS_HTTP_PATH")
    access_token = os.getenv("DATABRICKS_TOKEN")

    connection = None
    print("====== Attempting to connect to Databricks Compute... ======")

    # Test
    if not all([server_hostname, http_path, access_token]):
        print(
            "❌ Configuration Error: Missing or empty Databricks variables in the .env file.\n"
        )
        return

    try:

        connection = sql.connect(
            server_hostname=server_hostname,
            http_path=http_path,
            access_token=access_token,
        )

        print("✅ Connection established successfully! Creating cursor...")

        with connection.cursor() as cursor:
            cursor.execute("SELECT 1")
            result = cursor.fetchall()
            print("📊 Validation query result: \n", result)

    except InterfaceError as ie:
        print(f"❌ Connection Interface Error (InterfaceError): {ie}")
        print(
            "👉 Action Required: Please verify your SERVER_HOSTNAME or HTTP_PATH in the .env file."
        )

    except OperationalError as oe:
        print(f"❌ Connection Operational Error (OperationalError): {oe}")
        print(
            "👉 Action Required: Check if the Databricks Cluster is running and ensure your Access Token is valid."
        )

    except Error as e:
        print(f"❌ General Databricks SQL Error: {e}")

    except Exception as generic_e:
        print(f"❌ Unexpected System Exception: {generic_e}")

    finally:
        if connection:
            connection.close()
            print("🔒 Databricks connection closed safely.")


def main():
    check_leetcode_token_session()
    check_databricks_compute_access()


if __name__ == "__main__":
    main()
