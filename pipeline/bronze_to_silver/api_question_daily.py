from datetime import date
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from databricks.labs.dqx import check_funcs
from databricks.labs.dqx.rule import DQRowRule, DQDatasetRule
from .utils import (
    extract_data_from_bronze,
    data_quality_check,
    load_incremental_data_into_silver,
    load_quarantine_data_into_silver,
)

today = date.today()

checks = [
    # date: not null, not greater than today
    DQRowRule(
        name="date_is_not_null",
        criticality="error",
        check_func=check_funcs.is_not_null,
        column="date",
        user_metadata={"rule_category": "Completeness"},
    ),
    DQRowRule(
        name="date_is_not_in_future",
        criticality="warn",
        check_func=check_funcs.is_not_greater_than,
        column="date",
        check_func_kwargs={"limit": today},
        user_metadata={"rule_category": "Range/Validity"},
    ),
    DQDatasetRule(
        name="date_is_unique",
        criticality="error",
        check_func=check_funcs.is_unique,
        columns=["date"],
        user_metadata={"rule_category": "Uniqueness"},
    ),
    # question_id: not null, positive
    DQRowRule(
        name="question_id_is_not_null",
        criticality="error",
        check_func=check_funcs.is_not_null,
        column="question_id",
        user_metadata={"rule_category": "Completeness"},
    ),
    DQRowRule(
        name="question_id_is_positive",
        criticality="warn",
        check_func=check_funcs.is_not_less_than,
        column="question_id",
        check_func_kwargs={"limit": 1},
        user_metadata={"rule_category": "Range/Validity"},
    ),
]


def clean_data(df_bronze: DataFrame) -> DataFrame:
    return (
        df_bronze.withColumn("questionId", F.col("question")["questionId"])
        .withColumn("date", F.trim(F.col("date")))
        .withColumn("questionId", F.trim(F.col("questionId")))
        .withColumn("date", F.col("date").cast("date"))
        .withColumn("questionId", F.col("questionId").cast("int"))
        .withColumnRenamed("questionId", "question_id")
        .select("question_id", "date")
    )


def process_bts_daily_question(paths, logger):
    logger.info(f"Starting process question_daily dataset")

    print(f"   --- Extract daily question data ---")
    df_bronze = extract_data_from_bronze(paths["bronze_storage_data_path"])

    print(f"   --- Transform daily question data ---")
    df_clean = clean_data(df_bronze)
    valid_df, invalid_df = data_quality_check(df_clean, checks)

    print(f"   --- Incremental load daily question data ---")
    load_incremental_data_into_silver(valid_df, paths["silver_storage_data_path"])
    load_quarantine_data_into_silver(invalid_df, paths["silver_quarantine_data_path"])

    logger.info(
        f"Summary: valid_rows={valid_df.count()} | invalid_rows={invalid_df.count()}\n"
    )
