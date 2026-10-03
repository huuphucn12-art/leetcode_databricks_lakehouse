from src.config import SILVER_DIR
from pyspark.sql.types import StructField, StructType, StringType, IntegerType

path_contest_detail = f"{SILVER_DIR}contest_detail"


def init_silver_contest_detail(spark,dbutils):
    try:
        # Create Folder
        dbutils.fs.mkdirs(path_contest_detail)

        # Define schema
        contest_detail_schema = StructType(
            [
                StructField("contest_id", StringType(), False),
                StructField("question_id", IntegerType(), False),
                StructField("credit", IntegerType(), False),
                StructField("question_title_slug", StringType(), False),
            ]
        )

        # Create Dataframe
        df_silver_contest_detail = spark.createDataFrame(
            data=[], schema=contest_detail_schema
        )

        # Write Dataframe
        df_silver_contest_detail.write.format("delta").mode("overwrite").save(
            path_contest_detail
        )

        # Set CDF
        spark.sql(
            f"ALTER TABLE delta.`{path_contest_detail}` SET TBLPROPERTIES (delta.enableChangeDataFeed = true)"
        )
        print("   --- Create silver contest detail successfully ---")
    except Exception as e:
        print("      !!! Error: Get error while create silver contest detail")
        print(e)
