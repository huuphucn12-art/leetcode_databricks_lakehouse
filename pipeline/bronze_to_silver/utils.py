from datetime import date
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from databricks.sdk.runtime import spark
from databricks.sdk import WorkspaceClient
from databricks.labs.dqx.engine import DQEngine


def extract_data_from_bronze(path: str) -> DataFrame:
    try:
        df = spark.read.load(path).where(F.col("_ingested_date") == date.today())
        return df
    except Exception as e:
        raise Exception(
            f"Exception while extracting data from bronze layer: exception_type={type(e).__name__}, error={e}",
        )


def data_quality_check(df_clean, checks) -> tuple[DataFrame, DataFrame]:
    try:
        dq = DQEngine(WorkspaceClient())
        valid_df, invalid_df = dq.apply_checks_and_split(df_clean, checks)

        valid_df.drop("_errors", "_warnings")
        valid_df = valid_df.withColumn("_ingested_date", F.lit(date.today()))
        invalid_df = invalid_df.withColumn("quarantine_date", F.lit(date.today()))
        return valid_df, invalid_df

    except Exception as e:
        raise Exception(
            f"Exception while applying quality check on dataset: exception_type={type(e).__name__}, error={e}",
        )


def load_full_data_into_silver(df, path) -> None:
    try:
        df.write.format("delta").mode("overwrite").save(path)

    except Exception as e:
        raise Exception(
            f"Exception while loading full data into silver layer: exception_type={type(e).__name__}, error={e}",
        )


def load_incremental_data_into_silver(df, path) -> None:
    try:
        df.write.format("delta").mode("overwrite").option(
            "replaceWhere", f"_ingested_date = '{date.today()}'"
        ).save(path)

    except Exception as e:
        raise Exception(
            f"Exception while loading incremental data into silver layer: exception_type={type(e).__name__}, error={e}",
        )


def load_quarantine_data_into_silver(df, path) -> None:
    try:
        df.write.format("delta").mode("overwrite").option(
            "replaceWhere", f"quarantine_date = '{date.today()}'"
        ).save(path)

    except Exception as e:
        raise Exception(
            f"Exception while loading quarantine data into silver layer: exception_type={type(e).__name__}, error={e}",
        )
