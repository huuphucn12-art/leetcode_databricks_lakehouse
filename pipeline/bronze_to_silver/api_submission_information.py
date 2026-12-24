from datetime import date
from databricks.labs.dqx import check_funcs
from databricks.labs.dqx.engine import DQEngine
from databricks.labs.dqx.rule import DQRowRule, DQDatasetRule
from pyspark.sql.functions import col,trim,from_unixtime,to_date,lag,unix_timestamp,when, split,cast

from utility.bts_runner import BtsRunner


today = date.today().isoformat()

checks = [
    # sub_id: not null and unique
    DQRowRule(
        name="sub_id_is_not_null",
        criticality="error",
        check_func=check_funcs.is_not_null,
        column="sub_id",
        user_metadata={"rule_category":"Completeness"}
    ),
    DQDatasetRule(
        name="sub_id_is_unique",
        criticality="error",
        check_func=check_funcs.is_unique,
        columns=["sub_id"],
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

    # sub_date: between 2016-08-21 and today
    DQRowRule(
        name="sub_date_in_range_2016_08_21_to_today",
        criticality="warn",
        check_func=check_funcs.is_in_range,
        column="sub_date",
        check_func_kwargs={"min_limit": "2016-08-21", "max_limit": today},
        user_metadata={"rule_category":"Range/Validity"}
    ),
    # language: not null and in allowed list
    DQRowRule(
        name="language_is_not_null",
        criticality="warn",
        check_func=check_funcs.is_not_null,
        column="language",
        user_metadata={"rule_category":"Completeness"}
    ),
    DQRowRule(
        name="language_in_allowed_list",
        criticality="warn",
        check_func=check_funcs.is_in_list,
        check_func_kwargs={
            "column": "language",
            "allowed": ["'python3'", "'cpp'", "'mysql'", "'mssql'"]
        },
        user_metadata={"rule_category":"Range/Validity"}
    ),
    # status_display: not null and in allowed list
    DQRowRule(
        name="status_display_is_not_null",
        criticality="error",
        check_func=check_funcs.is_not_null,
        column="status_display",
        user_metadata={"rule_category":"Completeness"}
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
            ]
        },
        user_metadata={"rule_category":"Range/Validity"}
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
        user_metadata={"rule_category":"Range/Validity"}
    ),
]


DQEngine.validate_checks(checks)


def transform_data(df_bronze_submission):
    df_trim =df_bronze_submission.withColumn("id", trim(col("id")))\
        .withColumn("lang", trim(col("lang")))\
        .withColumn("memory", trim(col("memory")))\
        .withColumn("runtime", trim(col("runtime")))\
        .withColumn("statusDisplay", trim(col("statusDisplay")))\
        .withColumn("timestamp", trim(col("timestamp")))\
        .withColumn("titleSlug", trim(col("titleSlug")))

    df_cast = df_trim.withColumn("id", col("id").cast("long"))\
        .withColumn("timestamp", col("timestamp").cast("long"))\
        .withColumn("runtime", when(col("runtime")=="N/A",None).otherwise(split(col("runtime")," ")[0]).cast("integer"))\
        .withColumn("memory", when(col("memory")=="N/A",None).when(col("memory")=="0.0B",0.0).otherwise(split(trim(col("memory"))," ")[0]).cast("double"))

    df_date = df_cast.withColumn("timestamp", from_unixtime(col("timestamp")))\
        .withColumn("sub_date", to_date(col("timestamp")))

    df_rename = df_date.withColumnRenamed("id", "sub_id")\
        .withColumnRenamed("lang", "language")\
        .withColumnRenamed("runtime","runtime_ms")\
        .withColumnRenamed("memory","memory_mb")\
        .withColumnRenamed("titleSlug","question_title_slug")\
        .withColumnRenamed("statusDisplay","status_display")\
        .withColumnRenamed("lang","language")
    df_final = df_rename.select(
                    "sub_id","question_title_slug",
                    "sub_date","language",
                    "timestamp","status_display",
                    "runtime_ms","memory_mb",
                )
    return df_final



def process_bts_submission_information(runner: BtsRunner):
    runner.logger.info(f"Starting process {runner.dataset_name}")

    print(f"   --- Extract {runner.dataset_name} data ---")
    df_bronze = runner.extract_data_from_bronze("submission")

    print(f"   --- Transform {runner.dataset_name} data ---")
    df_clean = transform_data(df_bronze)
    valid_df, invalid_df = runner.data_quality_check(df_clean, checks)

    print(f"   --- Incremental load {runner.dataset_name} data ---")
    runner.load_data_into_silver(valid_df,invalid_df, key="sub_id", mode = "merge")
    
    runner.logger.info(f"Summary: valid_rows={valid_df.count()} | invalid_rows={invalid_df.count()}\n")
