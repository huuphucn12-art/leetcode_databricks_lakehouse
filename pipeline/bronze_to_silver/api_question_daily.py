from datetime import date
from databricks.labs.dqx import check_funcs
from databricks.labs.dqx.engine import DQEngine
from databricks.labs.dqx.rule import DQRowRule, DQDatasetRule
from pyspark.sql.functions import col, trim, year

from utility.bts_runner import BtsRunner

today = date.today()

checks = [
    # date: not null, not greater than today
    DQRowRule(
        name="date_is_not_null",
        criticality="error",
        check_func=check_funcs.is_not_null,
        column="date",
        user_metadata={"rule_category":"Completeness"}
    ),
    DQRowRule(
        name="date_is_not_in_future",
        criticality="warn",
        check_func=check_funcs.is_not_greater_than,
        column="date",
        check_func_kwargs={"limit": today},
        user_metadata={"rule_category":"Range/Validity"}
    ),
    DQDatasetRule(
        name="date_is_unique",
        criticality="error",
        check_func=check_funcs.is_unique,
        columns=["date"],
        user_metadata={"rule_category":"Uniqueness"}
    ),

    # question_id: not null, positive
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
        check_func_kwargs={"limit": 1},
        user_metadata={"rule_category":"Range/Validity"}

    ),
]

DQEngine.validate_checks(checks)

def transform_data(df_bronze):
    df_basic =df_bronze.withColumn("questionId", col("question")["questionId"])\
                .withColumn("date",trim(col("date")))\
                .withColumn("questionId",trim(col("questionId")))
    df_cast = df_basic.withColumn("date",col("date").cast("date"))\
                    .withColumn("questionId",col("questionId").cast("int"))
    df_profile = df_cast.withColumn("year",year(col("date")))\
                        .withColumnRenamed("questionId","question_id")
    df_final = df_profile.select("question_id","date","year")
    return df_final


def process_bts_daily_question(runner: BtsRunner):
    runner.logger.info(f"Starting process {runner.dataset_name}")

    print(f"   --- Extract {runner.dataset_name} data ---")
    df_bronze = runner.extract_data_from_bronze("question_daily")

    print(f"   --- Transform {runner.dataset_name} data ---")
    df_clean = transform_data(df_bronze)
    valid_df, invalid_df = runner.data_quality_check(df_clean, checks)

    print(f"   --- Incremental load {runner.dataset_name} data ---")
    runner.load_data_into_silver(valid_df,invalid_df, key="date", mode = "merge")
    
    runner.logger.info(f"Summary: valid_rows={valid_df.count()} | invalid_rows={invalid_df.count()}\n")
