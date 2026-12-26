from pyspark.sql import functions as F
from databricks.labs.dqx import check_funcs
from databricks.labs.dqx.engine import DQEngine
from databricks.labs.dqx.rule import DQRowRule, DQDatasetRule
from .utils import (
    extract_data_from_bronze,
    data_quality_check,
    load_incremental_data_into_silver,
    load_quarantine_data_into_silver,
)

checks = [
    # question_id: not null, positive, unique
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
        check_func_kwargs={"limit": 0},
        user_metadata={"rule_category": "Range/Validity"},
    ),
    DQDatasetRule(
        name="question_id_is_unique",
        criticality="error",
        check_func=check_funcs.is_unique,
        columns=["question_id"],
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
    # category_title: not null, in list
    DQRowRule(
        name="category_title_is_not_null",
        criticality="error",
        check_func=check_funcs.is_not_null,
        column="category_title",
        user_metadata={"rule_category": "Completeness"},
    ),
    DQRowRule(
        name="category_title_in_allowed_list",
        criticality="warn",
        check_func=check_funcs.is_in_list,
        check_func_kwargs={
            "column": "category_title",
            "allowed": ["'Algorithms'", "'Database'","'Shell'","'Concurrency'","'JavaScript'","'pandas'"],
        },
        user_metadata={"rule_category": "Range/Validity"},
    ),
    # difficulty: not null, in list
    DQRowRule(
        name="difficulty_is_not_null",
        criticality="error",
        check_func=check_funcs.is_not_null,
        column="difficulty",
        user_metadata={"rule_category": "Completeness"},
    ),
    DQRowRule(
        name="difficulty_in_allowed_list",
        criticality="error",
        check_func=check_funcs.is_in_list,
        check_func_kwargs={
            "column": "difficulty",
            "allowed": ["'Easy'", "'Medium'", "'Hard'"],
        },
        user_metadata={"rule_category": "Range/Validity"},
    ),
]
DQEngine.validate_checks(checks)


def clean_data(df_bronze):
    return (
        df_bronze.withColumn("difficulty", F.trim(F.col("difficulty")))
        .withColumn(
            "questionFrontendId", F.trim(F.col("questionFrontendId")).cast("integer")
        )
        .withColumn("questionId", F.trim(F.col("questionId")).cast("integer"))
        .withColumn("title", F.trim(F.col("title")))
        .withColumn("titleSlug", F.trim(F.col("titleSlug")))
        .withColumn("categoryTitle", F.trim(F.col("categoryTitle")))
        .withColumn(
            "difficulty",
            F.when(
                F.col("difficulty").isin(["Easy", "Hard", "Medium"]),
                F.col("difficulty"),
            ).otherwise("Unknown"),
        )
        .withColumnRenamed("questionFrontendId", "question_frontend_id")
        .withColumnRenamed("questionId", "question_id")
        .withColumnRenamed("titleSlug", "question_title_slug")
        .withColumnRenamed("categoryTitle", "category_title")
        .withColumnRenamed("title", "question_title")
        .select(
            "question_id",
            "question_frontend_id",
            "question_title",
            "question_title_slug",
            "category_title",
            "difficulty",
        )
    )


def process_bts_question_information(paths, logger):
    logger.info(f"Starting process question information dataset")

    print(f"   --- Extract question information data ---")
    df_bronze = extract_data_from_bronze(paths["bronze_storage_data_path"])

    print(f"   --- Transform question information data ---")
    df_clean = clean_data(df_bronze)
    valid_df, invalid_df = data_quality_check(df_clean, checks)

    print(f"   --- Incremental load question information data ---")
    load_incremental_data_into_silver(valid_df, paths["silver_storage_data_path"])
    load_quarantine_data_into_silver(invalid_df, paths["silver_quarantine_data_path"])

    logger.info(
        f"Summary: valid_rows={valid_df.count()} | invalid_rows={invalid_df.count()}\n"
    )
