from pyspark.sql.types import StructType, StructField, StringType, LongType
from src.config import BRONZE_DIR

path_sub_code = f"{BRONZE_DIR}sub_code"


def init_bronze_submission_code(spark, dbutils):
    try:
        # Create Folder
        dbutils.fs.mkdirs(path_sub_code)

        # Define schema
        sub_code_schema = StructType(
            [
                StructField("id", LongType(), True),
                StructField("timestamp", LongType(), True),
                StructField("lang", StringType(), True),
                StructField("runtime", StringType(), True),
                StructField("memory", StringType(), True),
                StructField("code", StringType(), True),
            ]
        )

        # Create dataframe
        df_sub_code = spark.createDataFrame(data=[], schema=sub_code_schema)

        # Write dataframe
        df_sub_code.write.format("delta").save(path_sub_code)

        # Set CDF
        spark.sql(
            f"ALTER TABLE delta.`{path_sub_code}` SET TBLPROPERTIES (delta.enableChangeDataFeed = true)"
        )
        print("   --- Create bronze submission code successfully ---")
    except Exception as e:
        print("      !!! Error: Get error while create bronze submission code")
        print(e)
