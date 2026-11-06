import os
import requests
from dotenv import load_dotenv, find_dotenv
from databricks import sql
from databricks.sdk import WorkspaceClient
from databricks.connect import DatabricksSession
from src.utility.config import *

load_dotenv(find_dotenv(), override=True)


def init_databricks_connections():
    w = WorkspaceClient()
    dbutils = w.dbutils
    spark = DatabricksSession.builder.serverless().getOrCreate()
    user = w.current_user.me()

    connection = sql.connect(
        server_hostname=os.getenv("DATABRICKS_HOST"),
        http_path=os.getenv("DATABRICKS_HTTP_PATH"),
        access_token=os.getenv("DATABRICKS_TOKEN"),
        catalog=CATALOG_NAME,
        schema=GOLD_SCHEMA,
    )
    print(f"      User name: {user.user_name}")
    print(f"      User id: {user.id}")

    return dbutils, spark, user, connection


def init_session_request():
    header = {
        "Content-Type": "application/json",
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)",
    }
    session = requests.session()
    session.headers.update(header)
    return session
