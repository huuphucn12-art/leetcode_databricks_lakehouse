import os
import requests
from databricks import sql
from databricks.sql.exc import Error, InterfaceError, OperationalError
from databricks.sdk.errors import DatabricksError
from databricks.connect import DatabricksSession
from pyspark.errors import PySparkException

def databricks_get_credential():
    server_hostname = os.getenv("DATABRICKS_HOST")
    http_path = os.getenv("DATABRICKS_HTTP_PATH")
    access_token = os.getenv("DATABRICKS_TOKEN")
    return server_hostname, http_path, access_token

def databricks_spark_session():
    connection = None
    message = ""
    try:
        spark = DatabricksSession.builder.serverless().getOrCreate()
        connection = True
        
    except (ConnectionError, TimeoutError) as exc:
        message = (
            f"Databricks Spark connection error: {exc}. "
            "Check DATABRICKS_HOST, network/VPN access, firewall rules, and workspace availability."
        )
    except (TypeError, ValueError) as exc:
        message = (
            f"Invalid Databricks Spark configuration: {exc}. "
            "Check the workspace configuration and Databricks Connect settings."
        )
    except DatabricksError as exc:
        message = (
            f"Databricks workspace or authentication error: {exc}. "
            "Check DATABRICKS_HOST, DATABRICKS_TOKEN, token validity, and serverless permissions."
        )
    except PySparkException as exc:
        message = (
            f"Databricks Spark execution error: {exc}. "
            "Check serverless availability, workspace permissions, and Databricks Connect compatibility."
        )
    except Exception as exc:
        message = (
            f"Unexpected Databricks Spark error: {exc}. "
            "Check the traceback, workspace configuration, and Databricks service status."
        )
    return connection,message

def databricks_sql_connector(server_hostname,http_path,access_token):
    connection = None
    connected = False
    message = ""
    try:
        connection = sql.connect(
            server_hostname=server_hostname,
            http_path=http_path,
            access_token=access_token,
            catalog="leetprod",
            schema="gold",
        )
        with connection.cursor() as cursor:
            cursor.execute("SELECT 1 AS connection_test")
            result = cursor.fetchone()
        if result is None or result[0] != 1:
            message = "Databricks connected but SELECT 1 did not return 1; check SQL warehouse health."
        else:
            connected = True
            message = "Databricks SQL connection and validation query succeeded."
    except InterfaceError as exc:
        message = (
            f"Databricks SQL interface/configuration error: {exc}. "
            "Check DATABRICKS_HOST format, DATABRICKS_HTTP_PATH, and workspace/network access."
        )
    except OperationalError as exc:
        message = (
            f"Databricks SQL operational error: {exc}. "
            "Check network connectivity, that the SQL warehouse is running, and that DATABRICKS_TOKEN "
            "is valid, unexpired, and authorized for this workspace."
        )
    except Error as exc:
        message = (
            f"Databricks SQL error: {exc}. "
            "Check warehouse permissions and access to catalog 'leetprod' and schema 'gold'."
        )
    except (TypeError, ValueError) as exc:
        message = (
            f"Invalid Databricks SQL connection configuration: {exc}. "
            "Check that DATABRICKS_HOST, DATABRICKS_HTTP_PATH, and DATABRICKS_TOKEN are correctly configured."
        )
    finally:
        if connection is not None:
            try:
                connection.close()
            except Error as exc:
                connected = False
                message = (
                    f"Databricks SQL error while closing the connection: {exc}. "
                    "Check the SQL warehouse status and retry the connection test."
                )

    return connected, message

def leetcode_get_cookies_session():
    leetcode_session = os.getenv("LEETCODE_SESSION")
    csrf_token = os.getenv("LEETCODE_CSRF_TOKEN")
    return leetcode_session, csrf_token

def leetcode_check_expired_cookies(leetcode_session,csrf_token):
    url = "https://leetcode.com/graphql"
    session = requests.Session()
    session.cookies.set("LEETCODE_SESSION", leetcode_session, domain="leetcode.com")
    session.cookies.set("csrftoken", csrf_token, domain="leetcode.com")
    response = session.post(
        url,
        json={"query": "{ userStatus { isSignedIn username } }"},
        timeout=30,
    )
    response.raise_for_status()
    user_status = response.json().get("data", {}).get("userStatus")
    return user_status 
