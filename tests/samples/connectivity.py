import os
import requests
from databricks import sql
from databricks.sdk import WorkspaceClient
from databricks.sdk.runtime import dbutils
from databricks.sql.exc import Error, InterfaceError, OperationalError

def databricks_get_credential():
    w = WorkspaceClient()
    db_host = w.config.host
    db_http_path = os.getenv("DATABRICKS_HTTP_PATH")
    if not db_http_path:
        warehouses = list(w.warehouses.list())
        db_http_path = warehouses[0].odbc_params.path
    db_token = w.config.authenticate()["Authorization"].split(" ")[1]
    return db_host,db_http_path, db_token

def databricks_sql_connector(server_hostname, http_path, access_token, catalog, schema):
    connection = None
    connected = False
    message = ""
    try:
        connection = sql.connect(
            server_hostname=server_hostname,
            http_path=http_path,
            access_token=access_token,
            catalog=catalog,
            schema=schema,
        )
        with connection.cursor() as cursor:
            cursor.execute("SELECT 1")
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

def leetcode_get_cookies_session(catalog, schema):
    if "LEETCODE_SESSION" in os.environ or "LEETCODE_CSRF_TOKEN" in os.environ:
        return (
            os.getenv("LEETCODE_SESSION", ""),
            os.getenv("LEETCODE_CSRF_TOKEN", ""),
        )

    leetcode_session = dbutils.secrets.get(catalog = catalog, schema = schema, key = "leetcode_session")
    csrf_token = dbutils.secrets.get(catalog = catalog, schema = schema, key = "leetcode_csrf_token")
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
