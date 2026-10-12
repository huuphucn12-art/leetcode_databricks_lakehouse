from pyspark.sql.types import StructType, StructField, StringType, LongType
from src.config import BRONZE_DIR

path_submission = f"{BRONZE_DIR}submission"


def init_bronze_submission_information(spark):
    try:
        # Define schema
        submission_schema = StructType(
            [
                StructField("id", LongType(), True),
                StructField("question_id", LongType(), True),
                StructField("timestamp", LongType(), True),
                StructField("status_display", StringType(), True),
                StructField("lang", StringType(), True),
                StructField("runtime", StringType(), True),
                StructField("memory", StringType(), True),
            ]
        )

        # Create Dataframe
        df_submission = spark.createDataFrame(data=[], schema=submission_schema)

        # Write Dataframe
        df_submission.write.format("delta").save(path_submission)

        # Set CDF
        spark.sql(
            f"ALTER TABLE delta.`{path_submission}` SET TBLPROPERTIES (delta.enableChangeDataFeed = true)"
        )
        print("   --- Create bronze submission information successfully ---")
    except Exception as e:
        print("      !!! Error: Get error while create bronze submission information")
        print(str(e).split("JVM stacktrace:")[0])
