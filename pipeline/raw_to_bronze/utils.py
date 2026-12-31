import time
import requests
from datetime import date
from delta.tables import DeltaTable
from pyspark.sql import functions as F
from databricks.sdk.runtime import spark, dbutils
from utility.times import is_valid_weekend

GRAPHQL_URL = "https://leetcode.com/graphql"

def create_leetcode_session(catalog_name: str, bronze_schema: str) -> requests.Session:
    leetcode_session = dbutils.secrets.get(
        catalog=catalog_name,
        schema=bronze_schema,
        key="LEETCODE_SESSION",
    )
    csrf_token = dbutils.secrets.get(
        catalog=catalog_name,
        schema=bronze_schema,
        key="LEETCODE_CSRF_TOKEN",
    )

    header = {
        "Content-Type": "application/json",
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)",
    }
    session = requests.session()
    session.headers.update(header)
    session.cookies.set("LEETCODE_SESSION", leetcode_session, domain="leetcode.com")
    session.cookies.set("csrftoken", csrf_token, domain="leetcode.com")
    return session

def is_empty_data(path) -> bool:
    try:
        folder = dbutils.fs.ls(path)
        if len(folder) > 1:
            return False
        else:
            return True
    except Exception as e:
        raise Exception(f"Exception while checking data exist: exception_type={type(e).__name__}, error={e}")


def get_fetching_type(frequency,path) -> str:
    if frequency == "weekly":
        if is_empty_data(path):
            return "full"
        else:
            if is_valid_weekend():
                return "update"
    elif frequency == "daily":
        if is_empty_data(path):
            return "full"
        else:
            return "update"
    return "none"

def post_with_retry(session, payload, max_retries=3):
    """Return the GraphQL "data" object, or raise. Never returns an empty fallback."""
    for attempt in range(max_retries + 1):
        response = session.post(GRAPHQL_URL, json=payload, timeout=30)
        retryable = response.status_code == 429 or response.status_code >= 500
        if retryable and attempt < max_retries:
            wait = 2 ** attempt
            print(f"      !!! HTTP {response.status_code}; retry {attempt + 1}/{max_retries} in {wait}s")
            time.sleep(wait)
            continue

        response.raise_for_status()
        body = response.json()
        if body.get("errors"):
            raise RuntimeError(f"GraphQL error: {body['errors']}")
        if body.get("data") is None:
            raise RuntimeError("GraphQL response has no data")
        return body["data"]


def load_full_data_into_bronze(data, path) -> None:
    if not data:
        return 
    try:
        df = spark.createDataFrame(data=data)\
            .withColumn("_ingested_date",F.lit(date.today()))
        df.write.format("delta").mode("overwrite").save(path)
        return
    except Exception as e:
        raise Exception(f"Exception while loading data: exception_type={type(e).__name__}, error={e}")


def load_incremental_data_into_bronze(data,path, key) -> None:
    if not data:
        return
    try:
        source_df = spark.createDataFrame(data=data)\
            .withColumn("_ingested_date",F.lit(date.today()))
        target_df = DeltaTable.forPath(spark,path)
        target_df.alias("target").merge(
            source=source_df.alias("source"),
            condition=f"target.{key} = source.{key}"
        )\
        .whenMatchedUpdateAll()\
        .whenNotMatchedInsertAll()\
        .execute()
        return 
    except Exception as e:
        raise Exception(f"Exception while merging data: exception_type={type(e).__name__}, error={e}")
