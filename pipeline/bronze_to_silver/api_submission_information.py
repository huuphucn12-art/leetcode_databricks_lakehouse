from datetime import date
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from databricks.sdk.runtime import spark
from databricks.labs.dqx import check_funcs
from databricks.labs.dqx.rule import DQRowRule, DQDatasetRule
from utility.logs import get_path
from utility.args import parse_args
from .utils import (
    extract_data_from_bronze,
    data_quality_check,
    load_incremental_data_into_silver,
    load_quarantine_data_into_silver,
)

args = parse_args()

checks = [
    # sub_id: not null and unique
    DQRowRule(
        name="sub_id_is_not_null",
        criticality="error",
        check_func=check_funcs.is_not_null,
        column="sub_id",
        user_metadata={"rule_category": "Completeness"},
    ),
    DQDatasetRule(
        name="sub_id_is_unique",
        criticality="error",
        check_func=check_funcs.is_unique,
        columns=["sub_id"],
        user_metadata={"rule_category": "Uniqueness"},
    ),
    # question_title_slug: not null
    DQRowRule(
        name="question_title_slug_is_not_null",
        criticality="error",
        check_func=check_funcs.is_not_null,
        column="question_title_slug",
        user_metadata={"rule_category": "Completeness"},
    ),
    # sub_date: between 2016-08-21 and today
    DQRowRule(
        name="sub_date_in_range_2016_08_21_to_today",
        criticality="warn",
        check_func=check_funcs.is_in_range,
        column="sub_date",
        check_func_kwargs={
            "min_limit": "2016-08-21",
            "max_limit": date.today().isoformat(),
        },
        user_metadata={"rule_category": "Range/Validity"},
    ),
    # language: not null and in allowed list
    DQRowRule(
        name="language_is_not_null",
        criticality="warn",
        check_func=check_funcs.is_not_null,
        column="language",
        user_metadata={"rule_category": "Completeness"},
    ),
    DQRowRule(
        name="language_in_allowed_list",
        criticality="warn",
        check_func=check_funcs.is_in_list,
        check_func_kwargs={
            "column": "language",
            "allowed": ["'python3'", "'cpp'", "'mysql'", "'mssql'"],
        },
        user_metadata={"rule_category": "Range/Validity"},
    ),
    # status_display: not null and in allowed list
    DQRowRule(
        name="status_display_is_not_null",
        criticality="error",
        check_func=check_funcs.is_not_null,
        column="status_display",
        user_metadata={"rule_category": "Completeness"},
    ),
    DQRowRule(
        name="status_display_in_allowed_list",
        criticality="error",
        check_func=check_funcs.is_in_list,
        check_func_kwargs={
            "column": "status_display",
            "allowed": [
                "'Accepted'",
                "'Wrong Answer'",
                "'Runtime Error'",
                "'Time Limit Exceeded'",
                "'Memory Limit'",
                "'Memory Limit Exceeded'",
                "'Output Limit Exceeded'"
            ],
        },
        user_metadata={"rule_category": "Range/Validity"},
    ),
    DQRowRule(
        name="runtime_ms_and_memory_mb_not_exactly_one_null",
        criticality="warn",
        check_func=check_funcs.sql_expression,
        check_func_kwargs={
            "expression": "(runtime_ms IS NULL) = (memory_mb IS NULL)",
            "msg": "runtime_ms and memory_mb must be both present or both null",
        },
        user_metadata={"rule_category": "Completeness"},
    ),
    # Accepted submission less than 1 minute after the previous Accepted submission
    # of the same question (question_title_slug is the question identifier;
    DQDatasetRule(
        name="same_question_accepted_gap_under_1_minute",
        criticality="error",
        filter="status_display = 'Accepted'",
        column="timestamp",
        check_func=check_funcs.sql_query,
        check_func_kwargs={
            "query": """
                SELECT sub_id,
                       gap_seconds < 60 AS condition
                FROM (
                    SELECT sub_id,
                           unix_timestamp(to_timestamp(timestamp))
                             - lag(unix_timestamp(to_timestamp(timestamp))) OVER (
                                 PARTITION BY question_title_slug
                                 ORDER BY to_timestamp(timestamp)
                             ) AS gap_seconds
                    FROM {{ input_view }}
                )
            """,
            "merge_columns": ["sub_id"],
            "condition_column": "condition",
            "msg": "same question accepted again less than 1 minute earlier",
        },
        user_metadata={"rule_category": "Range/Validity"},
    ),
]


def clean_data(df_bronze: DataFrame) -> DataFrame:
    return (
        df_bronze.withColumn("id", F.trim(F.col("id")))
        .withColumn("lang", F.trim(F.col("lang")))
        .withColumn("memory", F.trim(F.col("memory")))
        .withColumn("runtime", F.trim(F.col("runtime")))
        .withColumn("statusDisplay", F.trim(F.col("statusDisplay")))
        .withColumn("timestamp", F.trim(F.col("timestamp")))
        .withColumn("titleSlug", F.trim(F.col("titleSlug")))
        .withColumn("id", F.col("id").cast("long"))
        .withColumn("timestamp", F.col("timestamp").cast("long"))
        .withColumn(
            "runtime",
            F.when(F.col("runtime") == "N/A", None)
            .otherwise(F.split(F.col("runtime"), " ")[0])
            .cast("integer"),
        )
        .withColumn(
            "memory",
            F.when(F.col("memory") == "N/A", None)
            .when(F.col("memory") == "0.0B", 0.0)
            .otherwise(F.split(F.trim(F.col("memory")), " ")[0])
            .cast("double"),
        )
        .withColumn("timestamp", F.from_unixtime(F.col("timestamp")))
        .withColumn("sub_date", F.to_date(F.col("timestamp")))
        .withColumnRenamed("id", "sub_id")
        .withColumnRenamed("lang", "language")
        .withColumnRenamed("runtime", "runtime_ms")
        .withColumnRenamed("memory", "memory_mb")
        .withColumnRenamed("titleSlug", "question_title_slug")
        .withColumnRenamed("statusDisplay", "status_display")
        .withColumnRenamed("lang", "language")
        .select(
            "sub_id",
            "question_title_slug",
            "sub_date",
            "language",
            "timestamp",
            "status_display",
            "runtime_ms",
            "memory_mb",
        )
    )


def transform_data(df: DataFrame) -> DataFrame:
    silver_storage_path = get_path(args.catalog, args.silver, args.storage)
    df_question_info = spark.read.load(
        f"{silver_storage_path}/question_information"
    ).select("question_id", "question_title_slug")

    return (
        df.alias("s")
        .join(df_question_info.alias("q"), "question_title_slug", "left")
        .select(
            "s.sub_id",
            "q.question_id",
            "s.sub_date",
            "s.timestamp",
            "s.status_display",
            "s.language",
            "s.runtime_ms",
            "s.memory_mb",
            "s._ingested_date",
        )
    )


def process_bts_submission_information(paths, logger) -> None:
    logger.info(f"Starting process submission information dataset")

    print(f"   --- Extract submission information data ---")
    df_bronze = extract_data_from_bronze(paths["bronze_storage_data_path"])

    print(f"   --- Transform submission information data ---")
    df_clean = clean_data(df_bronze)
    valid_df, invalid_df = data_quality_check(df_clean, checks)
    valid_df = transform_data(valid_df)

    print(f"   --- Incremental load submission information data ---")
    load_incremental_data_into_silver(valid_df, paths["silver_storage_data_path"])
    load_quarantine_data_into_silver(invalid_df, paths["silver_quarantine_data_path"])

    logger.info(
        f"Summary: valid_rows={valid_df.count()} | invalid_rows={invalid_df.count()}\n"
    )
