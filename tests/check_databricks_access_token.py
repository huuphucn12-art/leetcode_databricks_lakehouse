import os
import requests
import sys
from databricks import sql
from databricks.sql.exc import Error, OperationalError, InterfaceError


def check_databricks_compute_access():
    # Get key
    server_hostname = os.getenv("DATABRICKS_SERVER_HOSTNAME")
    http_path = os.getenv("DATABRICKS_HTTP_PATH")
    access_token = os.getenv("DATABRICKS_ACCESS_TOKEN")
    connection = None
    print("====== Attempting to connect to Databricks Compute... ======")

    # Test
    if not all([server_hostname, http_path]):
        print(
            "❌ Configuration Error: Missing or empty Databricks variables in Repository secrets\n"
        )
        return False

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
            "👉 Action Required: Please verify your SERVER_HOSTNAME or HTTP_PATH in Repository secrets."
        )
        return False

    except OperationalError as oe:
        print(f"❌ Connection Operational Error (OperationalError): {oe}")
        print(
            "👉 Action Required: Check if the Databricks Cluster is running and ensure your Access Token is valid."
        )
        return False

    except Error as e:
        print(f"❌ General Databricks SQL Error: {e}")
        return False
    except Exception as generic_e:
        print(f"❌ Unexpected System Exception: {generic_e}")
        return False
    finally:
        if connection:
            connection.close()
            print("🔒 Databricks connection closed safely.")
            return True


def main():
    if not check_databricks_compute_access():
        sys.exit(1)


if __name__ == "__main__":
    main()
