from databricks.labs.dqx import check_funcs
from databricks.labs.dqx.rule import DQRowRule, DQDatasetRule
from databricks.labs.dqx.engine import DQEngine
from pyspark.sql.functions import col, trim, transform, explode
from .utils import (
    extract_data_from_bronze,
    data_quality_check,
    load_full_data_into_silver,
    load_quarantine_data_into_silver,
)
checks = [
    # question_id: not null, positive, and unique
    DQRowRule(
        name="question_id_is_not_null",
        criticality="error",
        check_func=check_funcs.is_not_null,
        column="question_id",
        user_metadata={"rule_category":"Completeness"}
    ),

    DQRowRule(
        name="question_id_is_positive",
        criticality="error",
        check_func=check_funcs.is_not_less_than,
        column="question_id",
        check_func_kwargs={"limit": 1},
        user_metadata={"rule_category":"Range/Validity"}
    ),
    DQDatasetRule(
        name="question_id_is_unique",
        criticality="error",
        check_func=check_funcs.is_unique,
        columns=["question_id"],
        user_metadata={"rule_category":"Uniqueness"}

    ),
    # topic_tags: not null and non-empty
    DQRowRule(
        name="topic_tag_is_not_null",
        criticality="error",
        check_func=check_funcs.is_not_null,
        column="topic_tag",
        user_metadata={"rule_category":"Completeness"}
    ),
    DQRowRule(
        name="topic_tag_is_not_empty",
        criticality="warn",
        check_func=check_funcs.is_not_empty,
        column="topic_tag",
        user_metadata={"rule_category":"Completeness"}
    ),
]

DQEngine.validate_checks(checks)


def clean_data(df_bronze_quest_topic):
    df_trim_cast = df_bronze_quest_topic.withColumn("questionId", col("questionId").cast("integer"))\
                    .withColumn("topicTags", transform(col("topicTags"),lambda x: trim(x["name"])))
    
    df_rename = df_trim_cast.withColumnRenamed("questionId", "question_id")\
                    .withColumnRenamed("topicTags", "topic_tag")
    
    df_final = df_rename.select("question_id", "topic_tag")
    
    return df_final

def transform_data(df):
    return df.withColumn("topic_tag",explode(col("topic_tag"))).select("question_id","topic_tag","_ingested_date")

def process_bts_question_topic(paths, logger):
    logger.info(f"Starting process question topic")

    print(f"   --- Extract question topic data ---")
    df_bronze = extract_data_from_bronze(paths["bronze_storage_data_path"])

    print(f"   --- Transform question topic data ---")
    df_clean = clean_data(df_bronze)
    valid_df, invalid_df = data_quality_check(df_clean, checks)
    valid_df = transform_data(valid_df)

    print(f"   --- Full load question topic data ---")
    load_full_data_into_silver(valid_df,paths["silver_storage_data_path"])
    load_quarantine_data_into_silver(invalid_df,paths["silver_quarantine_data_path"])
    
    logger.info(f"Summary: valid_rows={valid_df.count()} | invalid_rows={invalid_df.count()}\n")
