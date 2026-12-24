from databricks.labs.dqx import check_funcs
from databricks.labs.dqx.engine import DQEngine
from databricks.labs.dqx.rule import DQRowRule, DQDatasetRule
from pyspark.sql.functions import col, trim, when

from utility.bts_runner import BtsRunner

checks = [
    # question_id: not null, positive, unique
    DQRowRule(
        name="question_id_is_not_null",
        criticality="error",
        check_func=check_funcs.is_not_null,
        column="question_id",
        user_metadata={"rule_category":"Completeness"}
    ),
    DQRowRule(
        name="question_id_is_positive",
        criticality="warn",
        check_func=check_funcs.is_not_less_than,
        column="question_id",
        check_func_kwargs={"limit": 0},
        user_metadata={"rule_category":"Range/Validity"}
    ),
    DQDatasetRule(
        name="question_id_is_unique",
        criticality="error",
        check_func=check_funcs.is_unique,
        columns=["question_id"],
        user_metadata={"rule_category":"Uniqueness"}
    ),
    # question_title_slug: not null
    DQRowRule(
        name="question_title_slug_is_not_null",
        criticality="error",
        check_func=check_funcs.is_not_null,
        column="question_title_slug",
        user_metadata={"rule_category":"Completeness"}
    ),
    # category_title: not null, in list
    DQRowRule(
        name="category_title_is_not_null",
        criticality="error",
        check_func=check_funcs.is_not_null,
        column="category_title",
        user_metadata={"rule_category":"Completeness"}
    ),
    DQRowRule(
        name="category_title_in_allowed_list",
        criticality="warn",
        check_func=check_funcs.is_in_list,
        check_func_kwargs={
            "column": "category_title",
            "allowed": ["'Algorithms'", "'Database'"]
        },
        user_metadata={"rule_category":"Range/Validity"}
    ),
    # difficulty: not null, in list
    DQRowRule(
        name="difficulty_is_not_null",
        criticality="error",
        check_func=check_funcs.is_not_null,
        column="difficulty",
        user_metadata={"rule_category":"Completeness"}
    ),
    DQRowRule(
        name="difficulty_in_allowed_list",
        criticality="error",
        check_func=check_funcs.is_in_list,
        check_func_kwargs={
            "column": "difficulty",
            "allowed": ["'Easy'", "'Medium'", "'Hard'"]
        },
        user_metadata={"rule_category":"Range/Validity"}
    ),
]
DQEngine.validate_checks(checks)

def transform_data(df_bronze):
    df_trim_cast = df_bronze.withColumn("difficulty", trim(col("difficulty")))\
                    .withColumn("questionFrontendId", trim(col("questionFrontendId")).cast("integer"))\
                    .withColumn("questionId", trim(col("questionId")).cast("integer"))\
                    .withColumn("title", trim(col("title")))\
                    .withColumn("titleSlug", trim(col("titleSlug")))\
                    .withColumn("categoryTitle", trim(col("categoryTitle")))

    df_filter = df_trim_cast.withColumn(
            "difficulty",when(col("difficulty").isin(["Easy", "Hard", "Medium"]), col("difficulty")).otherwise("Unknown")
        )
    
    df_rename = df_filter.withColumnRenamed("questionFrontendId", "question_frontend_id")\
        .withColumnRenamed("questionId", "question_id")\
        .withColumnRenamed("titleSlug", "question_title_slug")\
        .withColumnRenamed("categoryTitle", "category_title")\
        .withColumnRenamed("title", "question_title")

    df_final = df_rename.select("question_id", "question_frontend_id",
                                "question_title","question_title_slug",
                                "category_title","difficulty")
    
    return df_final 


def process_bts_question_information(runner: BtsRunner):
    runner.logger.info(f"Starting process {runner.dataset_name}")

    print(f"   --- Extract {runner.dataset_name} data ---")
    df_bronze = runner.extract_data_from_bronze("question_information")

    print(f"   --- Transform {runner.dataset_name} data ---")
    df_clean = transform_data(df_bronze)
    valid_df, invalid_df = runner.data_quality_check(df_clean, checks)

    print(f"   --- Incremental load {runner.dataset_name} data ---")
    runner.load_data_into_silver(valid_df,invalid_df, key="question_id", mode = "merge")
    
    runner.logger.info(f"Summary: valid_rows={valid_df.count()} | invalid_rows={invalid_df.count()}\n")
