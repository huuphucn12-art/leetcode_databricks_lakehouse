from pyspark.sql.functions import col, trim
from delta.tables import DeltaTable
from src.utility.config import BRONZE_DIR,SILVER_DIR

path_bronze_quest_daily = f"{BRONZE_DIR}quest_daily"
path_silver_quest_daily = f"{SILVER_DIR}quest_daily"


def extract_quest_daily_data_from_bronze(spark):
    delta_quest_daily = DeltaTable.forPath(spark, path_bronze_quest_daily)
    version_latest = delta_quest_daily.history(1).select("version").collect()[0][0]
    
    df = (
        spark.read.format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", version_latest)
        .load(path_bronze_quest_daily)
    )
    return df


def transform_quest_daily_data_bronze(df_bronze_quest_daily):
    df_trim_cast =df_bronze_quest_daily.withColumn("questionId", trim(col("questionId")).cast("integer"))\
                .withColumn("date", trim(col("date")).cast("date"))
    df_rename = df_trim_cast.withColumnRenamed("questionId", "question_id")

    df_final = df_rename.select("question_id","date", "year")
    return df_final


def load_quest_daily_data_into_silver(spark, df_trans_quest_daily):
    try:
        delta_silver_quest_daily = DeltaTable.forPath(spark, path_silver_quest_daily)
        (
            delta_silver_quest_daily.alias("target").merge(
                source=df_trans_quest_daily.alias("source"), 
                condition="target.date = source.date"
            )
            .whenNotMatchedInsert(
                values={
                    "question_id": "source.question_id",
                    "date": "source.date",
                    "year": "source.year"
                }
            )
            .execute()
        )
        return True
    except:
        return False

def process_bts_question_daily(spark):
    print("   --- Extract Question Daily data from Bronze layer ---")
    df_bronze_quest_daily = extract_quest_daily_data_from_bronze(spark)

    print("   --- Transform Question Daily data ---")
    df_trans_quest_daily = transform_quest_daily_data_bronze(df_bronze_quest_daily)

    print("   --- Incremental load Question Daily data into Silver layer ---")
    is_write = load_quest_daily_data_into_silver(spark, df_trans_quest_daily)
    
    if is_write:
        print(" ===== Successfully Load Question Daily data into Silver layer =====\n")
    else:
        print(" !!! Get error while merging Question Daily data into Silver layer")