from src.config import SILVER_DIR
from pyspark.sql.types import (
    StructField,
    StructType,
    StringType,
    IntegerType,
    LongType,
    DateType,
)

path_sub_infor = f"{SILVER_DIR}sub_infor"


def init_silver_submission_information(spark):
    try:
        # Define schema
        sub_infor_schema = StructType(
            [
                StructField("sub_id", LongType(), False),
                StructField("question_id", IntegerType(), False),
                StructField("sub_date", DateType(), False),
                StructField("language", StringType(), False),
                StructField("timestamp", StringType(), True),
                StructField("status_display", StringType(), False),
                StructField("runtime", StringType(), False),
                StructField("memory", StringType(), False),
            ]
        )

        # Create Dataframe
        df_silver_sub_infor = spark.createDataFrame(data=[], schema=sub_infor_schema)

        # Write Dataframe
        df_silver_sub_infor.write.format("delta").mode("overwrite").save(path_sub_infor)

        # Set CDF
        spark.sql(
            f"ALTER TABLE delta.`{path_sub_infor}` SET TBLPROPERTIES (delta.enableChangeDataFeed = true)"
        )
        print("   --- Create silver submission information successfully ---")
    except Exception as e:
        print("      !!! Error: Get error while create silver submission information")
        print(str(e).split("JVM stacktrace:")[0])
