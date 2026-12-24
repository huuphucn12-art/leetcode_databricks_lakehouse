from datetime import date
from databricks.labs.dqx import check_funcs
from databricks.labs.dqx.engine import DQEngine
from databricks.labs.dqx.rule import DQRowRule, DQDatasetRule
from pyspark.sql import Column
from pyspark.sql.functions import trim, transform,exists, when,lit,col, transform_values, to_date,from_unixtime

from utility.bts_runner import BtsRunner

today = date.today().isoformat()

def question_id_is_not_null_and_positive(questions: Column) -> Column:
    """Every question in the array has a non-null questionId greater than 0."""
    question_id = transform(questions, lambda q: q["questionId"])

    def is_invalid(q: Column) -> Column:
        return q.isNull() | (q <= 0)

    passed = ~exists(question_id, is_invalid)
    return when(passed, lit(None).cast("string")).otherwise(
        lit("questions contains a null or non-positive questionId")
    )


def question_credit_is_in_range_1_to_10(questions: Column) -> Column:
    """Every question in the array has a credit between 1 and 10 (inclusive)."""
    credit = transform(questions, lambda q: q["credit"])

    def is_invalid(c: Column) -> Column:
        return c.isNull() | (c < 1) | (c > 10)

    passed = credit.isNotNull() & ~exists(credit, is_invalid)
    return when(passed, lit(None).cast("string")).otherwise(
        lit("questions contains a credit outside 1-10 or a null")
    )

checks = [
    # contest_title_slug: not null, match pattern, unique
    DQRowRule(
        name="contest_title_slug_is_not_null",
        criticality="error",
        check_func=check_funcs.is_not_null,
        column="contest_title_slug",
        user_metadata={"rule_category":"Completeness"}
    ),
    DQRowRule(
        name="contest_title_slug_matches_pattern",
        criticality="warn",
        check_func=check_funcs.regex_match,
        column="contest_title_slug",
        check_func_kwargs={"regex": ".*-contest-.*"},
        user_metadata={"rule_category":"Range/Validity"}
    ),
    DQDatasetRule(
        name="contest_title_slug_is_unique",
        criticality="error",
        check_func=check_funcs.is_unique,
        columns=["contest_title_slug"],
        user_metadata={"rule_category":"Uniqueness"}
    ),
    # date: in range
    DQRowRule(
        name="date_in_range_2016_08_21_to_today",
        criticality="warn",
        check_func=check_funcs.is_in_range,
        column="date",
        check_func_kwargs={"min_limit": "2016-08-21", "max_limit": today},
        user_metadata={"rule_category":"Range/Validity"}
    ),
    # questions 
    DQRowRule(
        name="questions_question_id_not_null_and_positive",
        criticality="error",
        check_func=question_id_is_not_null_and_positive,
        check_func_args=["questions"],
        user_metadata={"rule_category":"Completeness"}
    ),
    DQRowRule(
        name="questions_credit_in_range_1_to_10",
        criticality="warn",
        check_func=question_credit_is_in_range_1_to_10,
        check_func_args=["questions"],
        user_metadata={"rule_category":"Range/Validity"}
    ),
]
DQEngine.validate_checks(checks)

def transform_data(df_bronze):
    df_trim_cast = df_bronze.withColumn("title", trim(col("title")))\
                        .withColumn("titleSlug", trim(col("titleSlug")))\
                        .withColumn("questions",transform(col("questions"), 
                                          lambda x: transform_values(x,lambda k,v: trim(v).cast("integer"))))
    df_date = df_trim_cast.withColumn("startTime", from_unixtime(col("startTime")))\
                            .withColumn("date", to_date(col("startTime")))
    df_rename = df_date.withColumnRenamed("titleSlug", "contest_title_slug")\
                    .withColumnRenamed("startTime", "start_time")\
                    .withColumnRenamed("title", "contest_title")
    df_clean = df_rename.select("contest_title_slug","contest_title","date","start_time","questions")

    return df_clean

def process_bts_contest_information(runner: BtsRunner):
    runner.logger.info(f"Starting process {runner.dataset_name}")

    print(f"   --- Extract {runner.dataset_name} data ---")
    df_bronze = runner.extract_data_from_bronze("contest")

    print(f"   --- Transform {runner.dataset_name} data ---")
    df_clean = transform_data(df_bronze)
    valid_df, invalid_df = runner.data_quality_check(df_clean, checks)

    print(f"   --- Incremental load {runner.dataset_name} data ---")
    runner.load_data_into_silver(valid_df,invalid_df, key="contest_title_slug", mode = "merge")
    
    runner.logger.info(f"Summary: valid_rows={valid_df.count()} | invalid_rows={invalid_df.count()}\n")
