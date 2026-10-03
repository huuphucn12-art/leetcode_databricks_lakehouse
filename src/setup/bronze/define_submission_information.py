from pyspark.sql.types import StructType, StructField, StringType, LongType
from src.config import BRONZE_DIR

path_sub_infor = f"{BRONZE_DIR}sub_infor"


def init_bronze_submission_information(spark,dbutils):
    try:
        # Create Folder
        dbutils.fs.mkdirs(path_sub_infor)

        # Define schema
        sub_infor_schema = StructType(
            [
                StructField("id", LongType(), True),
                StructField("question_id", LongType(), True),
                StructField("timestamp", LongType(), True),
                StructField("status_display", StringType(), True),
            ]
        )

        # Create Dataframe
        df_sub_infor = spark.createDataFrame(data=[], schema=sub_infor_schema)

        # Write Dataframe
        df_sub_infor.write.format("delta").save(path_sub_infor)

        # Set CDF
        spark.sql(
            f"ALTER TABLE delta.`{path_sub_infor}` SET TBLPROPERTIES (delta.enableChangeDataFeed = true)"
        )
        print("   --- Create bronze submission information successfully ---")
    except Exception as e:
        print("      !!! Error: Get error while create bronze submission information")
        print(e)
