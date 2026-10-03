from pyspark.sql.functions import col, trim
from delta.tables import DeltaTable
from src.config import BRONZE_DIR, SILVER_DIR

# Định nghĩa các biến cấu hình đường dẫn
path_bronze_sub_code = f"{BRONZE_DIR}sub_code"
path_silver_sub_infor = f"{SILVER_DIR}sub_infor"
path_silver_sub_code = f"{SILVER_DIR}sub_code"


def extract_data_bronze(spark):
    delta_sub_code = DeltaTable.forPath(spark, path_bronze_sub_code)
    version_latest_code = delta_sub_code.history(1).select("version").collect()[0][0]
    
    df_bronze_sub_code = (
        spark.read.format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", version_latest_code)
        .load(path_bronze_sub_code)
    )

    delta_silver_sub_infor = DeltaTable.forPath(spark, path_silver_sub_infor)
    version_latest_infor = delta_silver_sub_infor.history(1).select("version").collect()[0][0]
    
    df_update_silver_sub_infor = (
        spark.read.format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", version_latest_infor)
        .load(path_silver_sub_infor)
    )

    df_filtered_sub_code = (
        df_update_silver_sub_infor.alias("i").select("sub_id")
        .join(df_bronze_sub_code.alias("c"), col("i.sub_id") == col("c.id"), "inner")
        .select("c.id", "c.lang", "c.memory", "c.runtime", "c.code")
    )
    
    return df_filtered_sub_code


def transform_data_bronze(df):
    # Làm sạch dữ liệu và chuẩn hóa tên cột
    df_cleaned = (
        df.withColumn("lang", trim(col("lang")))
        .withColumn("memory", trim(col("memory")))
        .withColumn("runtime", trim(col("runtime")))
        .withColumnRenamed("id", "sub_id")
        .withColumnRenamed("lang", "language")
    )
    return df_cleaned


def load_data_bronze_to_silver(spark, df_update_sub_code):
    max_retries = 2
    for i in range(1, max_retries + 1):
        try:
            delta_silver_sub_code = DeltaTable.forPath(spark, path_silver_sub_code)
            
            delta_silver_sub_code.alias("target")\
                .merge(
                    source=df_update_sub_code.alias("source"),
                    condition="target.sub_id = source.sub_id"
                )\
                .whenNotMatchedInsert(values={
                    "sub_id": "source.sub_id",
                    "language": "source.language",
                    "runtime": "source.runtime",
                    "memory": "source.memory",
                    "code": "source.code"
                })\
                .execute()
            return True
        except Exception as e:
            print(f"Error: {e}")
            print(f"Retry Merge data {i}/{max_retries}")
    return False


def process_bts_sub_code(spark):
    print("   --- Extract Submission Code data (Join Bronze & Silver) ---")
    df_bronze_sub_code = extract_data_bronze(spark)

    print("   --- Transform Submission Code data ---")
    df_update_sub_code = transform_data_bronze(df_bronze_sub_code)

    print("   --- Incremental load Submission Code data into Silver layer ---")
    is_write = load_data_bronze_to_silver(spark, df_update_sub_code)
    
    if is_write:
        print(
            " ===== Successfully merged Submission Code data to the silver layer =====\n"
        )
    else:
        print(
            "       !!! Get error while merging Submission Code data to the silver layer"
        )