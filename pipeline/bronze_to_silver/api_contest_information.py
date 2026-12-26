from datetime import date
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from databricks.labs.dqx import check_funcs
from databricks.labs.dqx.rule import DQRowRule, DQDatasetRule
from .utils import (
    extract_data_from_bronze,
    data_quality_check,
    load_incremental_data_into_silver,
    load_quarantine_data_into_silver,
)


def question_id_is_not_null_and_positive(questions: Column) -> Column:
    """Every question in the array has a non-null questionId greater than 0."""
    question_id = F.transform(questions, lambda q: q["questionId"])

    def is_invalid(q: Column) -> Column:
        return q.isNull() | (q <= 0)

    passed = ~F.exists(question_id, is_invalid)
    return F.when(passed, F.lit(None).cast("string")).otherwise(
        F.lit("questions contains a null or non-positive questionId")
    )


def question_credit_is_in_range_1_to_10(questions: Column) -> Column:
    """Every question in the array has a credit between 1 and 10 (inclusive)."""
    credit = F.transform(questions, lambda q: q["credit"])

    def is_invalid(c: Column) -> Column:
        return c.isNull() | (c < 1) | (c > 10)

    passed = credit.isNotNull() & ~F.exists(credit, is_invalid)
    return F.when(passed, F.lit(None).cast("string")).otherwise(
        F.lit("questions contains a credit outside 1-10 or a null")
    )


checks = [
    # contest_title_slug: not null, match pattern, unique
    DQRowRule(
        name="contest_title_slug_is_not_null",
        criticality="error",
        check_func=check_funcs.is_not_null,
        column="contest_title_slug",
        user_metadata={"rule_category": "Completeness"},
    ),
    DQRowRule(
        name="contest_title_slug_matches_pattern",
        criticality="warn",
        check_func=check_funcs.regex_match,
        column="contest_title_slug",
        check_func_kwargs={"regex": ".*-contest-.*"},
        user_metadata={"rule_category": "Range/Validity"},
    ),
    DQDatasetRule(
        name="contest_title_slug_is_unique",
        criticality="error",
        check_func=check_funcs.is_unique,
        columns=["contest_title_slug"],
        user_metadata={"rule_category": "Uniqueness"},
    ),
    # date: in range
    DQRowRule(
        name="date_in_range_2016_08_21_to_today",
        criticality="warn",
        check_func=check_funcs.is_in_range,
        column="date",
        check_func_kwargs={
            "min_limit": "2016-08-21",
            "max_limit": date.today().isoformat(),
        },
        user_metadata={"rule_category": "Range/Validity"},
    ),
    # questions
    DQRowRule(
        name="questions_question_id_not_null_and_positive",
        criticality="error",
        check_func=question_id_is_not_null_and_positive,
        check_func_args=["questions"],
        user_metadata={"rule_category": "Completeness"},
    ),
    DQRowRule(
        name="questions_credit_in_range_1_to_10",
        criticality="warn",
        check_func=question_credit_is_in_range_1_to_10,
        check_func_args=["questions"],
        user_metadata={"rule_category": "Range/Validity"},
    ),
]


def clean_data(df_bronze: DataFrame) -> DataFrame:
    return (
        df_bronze.withColumn("title", F.trim(F.col("title")))
        .withColumn("titleSlug", F.trim(F.col("titleSlug")))
        .withColumn(
            "questions",
            F.transform(
                F.col("questions"),
                lambda x: F.transform_values(x, lambda k, v: F.trim(v).cast("integer")),
            ),
        )
        .withColumn("startTime", F.from_unixtime(F.col("startTime")))
        .withColumn("date", F.to_date(F.col("startTime")))
        .withColumnRenamed("titleSlug", "contest_title_slug")
        .withColumnRenamed("startTime", "start_time")
        .withColumnRenamed("title", "contest_title")
        .select(
            "contest_title_slug", "contest_title", "date", "start_time", "questions"
        )
    )


def transform_data(df) -> DataFrame:
    return (
        df.withColumn("questions", F.explode(F.col("questions")))
        .withColumn("questionId", F.col("questions")["questionId"])
        .withColumn("credit", F.col("questions")["credit"])
        .withColumn(
            "contest_id", F.xxhash64("contest_title_slug", "questionId", "credit")
        )
        .withColumnRenamed("questionId", "question_id")
        .select(
            "contest_id",
            "contest_title_slug",
            "contest_title",
            "start_time",
            "question_id",
            "credit",
            "_ingested_date",
        )
    )


def process_bts_contest_information(paths, logger) -> None:
    logger.info(f"Starting process contest")

    print(f"   --- Extract contest data ---")
    df_bronze = extract_data_from_bronze(paths["bronze_storage_data_path"])

    print(f"   --- Transform contest data ---")
    df_clean = clean_data(df_bronze)
    valid_df, invalid_df = data_quality_check(df_clean, checks)
    valid_df = transform_data(valid_df)

    print(f"   --- Incremental load contest data ---")
    load_incremental_data_into_silver(valid_df, paths["silver_storage_data_path"])
    load_quarantine_data_into_silver(invalid_df, paths["silver_quarantine_data_path"])

    logger.info(
        f"Summary: valid_rows={valid_df.count()} | invalid_rows={invalid_df.count()}\n"
    )
