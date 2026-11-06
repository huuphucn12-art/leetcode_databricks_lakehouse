from datetime import datetime, timezone
from delta.tables import DeltaTable

DAY_SECOND = 86400
WEEK_SECOND = 604800


def is_empty_data(dbutils, path):
    folder = dbutils.fs.ls(path)
    if len(folder) > 1:
        return False
    else:
        return True


def is_valid_weekend():
    now = datetime.now(timezone.utc)
    return now.isoweekday() == 7


def is_valid_second_timestamp(timestamp, mode):
    past = datetime.fromtimestamp(timestamp)
    now = datetime.now()
    gap = (now - past).total_seconds()
    if mode == "DAY":
        return gap <= DAY_SECOND
    elif mode == "WEEK":
        return gap <= WEEK_SECOND


def merge_data_into_bronze(spark, data: list, path: str, key: str):
    try:
        df = spark.createDataFrame(data=data)
        delta_bronze_submission = DeltaTable.forPath(spark, path)
        delta_bronze_submission.alias("target").merge(
            source=df.alias("source"), condition=f"target.{key} = source.{key}"
        ).whenNotMatchedInsertAll().execute()
        return True
    except:
        return False
