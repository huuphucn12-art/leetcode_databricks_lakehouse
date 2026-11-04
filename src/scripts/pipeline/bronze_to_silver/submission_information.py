from pyspark.sql.functions import col,trim,from_unixtime,to_date,lag,unix_timestamp,when, split,cast
from pyspark.sql import Window
from delta.tables import DeltaTable
from src.utility.config import BRONZE_DIR,SILVER_DIR

path_bronze_submission = f"{BRONZE_DIR}submission"
path_silver_submission = f"{SILVER_DIR}submission"


def extract_sub_infor_data_from_bronze(spark):
    delta_submission = DeltaTable.forPath(spark, path_bronze_submission)
    version_latest = delta_submission.history(1).select("version").collect()[0][0]

    df = (
        spark.read.format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", version_latest)
        .load(path_bronze_submission)
    )
    return df

def transform_sub_infor_data_bronze(df_raw):
    win_pre = Window.partitionBy("titleSlug").orderBy("timestamp")

    df_trans_trim =df_raw.withColumn("id", trim(col("id")))\
        .withColumn("lang", trim(col("lang")))\
        .withColumn("memory", trim(col("memory")))\
        .withColumn("runtime", trim(col("runtime")))\
        .withColumn("statusDisplay", trim(col("statusDisplay")))\
        .withColumn("timestamp", trim(col("timestamp")))\
        .withColumn("titleSlug", trim(col("titleSlug")))

    df_trans_cast = df_trans_trim.withColumn("id", col("id").cast("long"))\
        .withColumn("timestamp", col("timestamp").cast("long"))\
        .withColumn("runtime", when(col("runtime")=="N/A",None).otherwise(split(col("runtime")," ")[0]).cast("integer"))\
        .withColumn("memory", when(col("memory")=="N/A",None).when(col("memory")=="0.0B",0.0).otherwise(split(trim(col("memory"))," ")[0]).cast("double"))

    df_trans_date = df_trans_cast.withColumn("timestamp", from_unixtime(col("timestamp")))\
        .withColumn("sub_date", to_date(col("timestamp")))

    df_trans_filter = df_trans_date.withColumn("pre_time", lag("timestamp").over(win_pre))\
        .withColumn("pre_status", lag("statusDisplay").over(win_pre))\
        .withColumn(
            "flag",
            when((col("statusDisplay") == "Accepted")&(col("pre_status") == "Accepted")&
                (
                    (unix_timestamp(col("timestamp")) - unix_timestamp(col("pre_time")))<= 60
                ),
                1,
            ).otherwise(0),
        )\
        .where(col("flag") == 0)
    df_trans_rename = df_trans_filter.withColumnRenamed("id", "sub_id")\
        .withColumnRenamed("lang", "language")\
        .withColumnRenamed("runtime","runtime_ms")\
        .withColumnRenamed("memory","memory_mb")\
        .withColumnRenamed("titleSlug","question_title_slug")\
        .withColumnRenamed("statusDisplay","status_display")\
        .withColumnRenamed("lang","language")
    df_trans_final = df_trans_rename.select(
                "sub_id","question_title_slug",
                "sub_date","language",
                "timestamp","status_display",
                "runtime_ms","memory_mb",
                )
    return df_trans_final


def load_sub_infor_data_into_silver(spark, df_trans_submission):
    try:
        delta_silver_submission = DeltaTable.forPath(spark, path_silver_submission)

        delta_silver_submission.alias("target").merge(
            source=df_trans_submission.alias("source"),
            condition="target.sub_id = source.sub_id",
        ).whenNotMatchedInsert(
            values={
                "sub_id": "source.sub_id",
                "question_title_slug": "source.question_title_slug",
                "sub_date": "source.sub_date",
                "language": "source.language",
                "timestamp": "source.timestamp",
                "status_display": "source.status_display",
                "runtime_ms": "source.runtime_ms",
                "memory_mb": "source.memory_mb",
            }
        ).execute()
        return True
    except Exception as e:
        print(f"Error: {e}")
        return False


def process_bts_submission_information(spark):
    print("   --- Extract Submission Information data from Bronze layer ---")
    df_bronze_submission = extract_sub_infor_data_from_bronze(spark)

    print("   --- Transform Submission Information data ---")
    df_update_submission = transform_sub_infor_data_bronze(df_bronze_submission)

    print("   --- Incremental load Submission Information data into Silver layer ---")
    is_write = load_sub_infor_data_into_silver(spark, df_update_submission)

    if is_write:
        print(
            " ===== Successfully load Submission Information data into Silver layer =====\n"
        )
    else:
        print(
            "       !!! Get error while merging Submission Information data into Silver layer"
        )
