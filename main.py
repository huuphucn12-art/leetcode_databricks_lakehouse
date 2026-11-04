import os
from dotenv import load_dotenv, find_dotenv
from databricks import sql
from databricks.sdk import WorkspaceClient
from databricks.connect import DatabricksSession

from src.utility import *
from src.scripts.pipeline.raw_to_bronze import *
from src.scripts.pipeline.bronze_to_silver import *
from src.scripts.pipeline.silver_to_gold import *

from src.scripts.setup.bronze import *
from src.scripts.setup.silver import *
from src.scripts.setup.gold import *

load_dotenv(find_dotenv(), override=True)

# Step 1
print("---------------------------------------------------------")
print("====== STEP 1: Verify Authentication to Databricks ======")
w = WorkspaceClient()

dbutils = w.dbutils
spark = DatabricksSession.builder.serverless().getOrCreate()
user = w.current_user.me()

connection = sql.connect(
    server_hostname=os.getenv("DATABRICKS_HOST"),
    http_path=os.getenv("DATABRICKS_HTTP_PATH"),
    access_token=os.getenv("DATABRICKS_TOKEN"),
    catalog=CATALOG_NAME,
    schema=GOLD_SCHEMA,
)

print(f"      User name: {user.user_name}")
print(f"      User id: {user.id}")
print("====== STEP 1 completed successfully ======")
print("---------------------------------------------------------\n")

# Step 2
print("---------------------------------------------------------")
print("====== STEP 2: Setup Objects ======\n")
print(" ===== Init Unity Catalog Objects =====")
try:
    spark.sql(f"USE CATALOG {CATALOG_NAME}")
    print(f"   --- Catalog {CATALOG_NAME} is available ---")
except:
    print(f"   --- Catalog {CATALOG_NAME} is not available ---")
    print(f"   --- Process init unity catalog objects ---")

    spark.sql(f"""CREATE CATALOG IF NOT EXISTS `{CATALOG_NAME}`""")
    spark.sql(f"""CREATE SCHEMA IF NOT EXISTS `{CATALOG_NAME}`.`{BRONZE_SCHEMA}`""")
    spark.sql(f"""CREATE SCHEMA IF NOT EXISTS `{CATALOG_NAME}`.`{SILVER_SCHEMA}`""")
    spark.sql(f"""CREATE SCHEMA IF NOT EXISTS `{CATALOG_NAME}`.`{GOLD_SCHEMA}`""")
    spark.sql(
        f"""CREATE VOLUME IF NOT EXISTS `{CATALOG_NAME}`.`{BRONZE_SCHEMA}`.`{VOLUME_NAME}`"""
    )
    spark.sql(
        f"""CREATE VOLUME IF NOT EXISTS `{CATALOG_NAME}`.`{SILVER_SCHEMA}`.`{VOLUME_NAME}`"""
    )
    spark.sql(
        f"""CREATE VOLUME IF NOT EXISTS `{CATALOG_NAME}`.`{GOLD_SCHEMA}`.`{VOLUME_NAME}`"""
    )

    print(" ===== Init Bronze Layer =====")
    init_bronze_question_information(spark)
    init_bronze_question_topic(spark)
    init_bronze_question_daily(spark)
    init_bronze_submission_information(spark)
    init_bronze_contest_information(spark)

    print(" ===== Init Silver Layer =====")
    init_silver_question_information(spark)
    init_silver_question_topic(spark)
    init_silver_question_daily(spark)
    init_silver_submission_information(spark)
    init_silver_contest_information(spark)

    print(" ===== Init Gold Layer =====")
    init_gold_dim_question(spark)
    init_gold_dim_topic(spark)
    init_gold_dim_daily(spark)
    init_gold_dim_contest(spark)
    init_gold_dim_submission(spark)
    print("   --- Initialization unity catalog objects completed successfully ---")

print("====== STEP 2 completed successfully ======")
print("---------------------------------------------------------\n")


# Step 3
print("---------------------------------------------------------")
print("====== STEP 3: Raw to Bronze ======\n")
print(" ===== Load Submission Data =====")
load_submission_data(spark, dbutils)
print(" ===== Load Question Information Data =====")
load_question_information(spark, dbutils)
print(" ===== Load Question Topic Data =====")
load_question_topic(spark, dbutils)
print(" ===== Load Daily Question Data =====")
load_question_daily(spark, dbutils)
print(" ===== Load Contest Data =====")
load_contest_data(spark, dbutils)
print("===== STEP 3 completed successfully =====")
print("---------------------------------------------------------\n")

# Step 4
print("---------------------------------------------------------")
print("====== STEP 4: Bronze to Silver ======\n")
print(" ===== Processing Question Information Data ===== ")
process_bts_question_infor(spark)
print(" ===== Processing Question Topic Data ===== ")
process_bts_question_topic(spark)
print(" ===== Processing Question Daily Data ===== ")
process_bts_question_daily(spark)
print(" ===== Processing Submission Information Data ===== ")
process_bts_submission_information(spark)
print(" ===== Processing Contest Information Data ===== ")
process_bts_contest_infor(spark)
print("====== STEP 4 completed successfully =====")
print("---------------------------------------------------------\n")

# Step 5
print("---------------------------------------------------------")
print("====== STEP 5: Silver to Gold ======\n")

print(" ===== Processing Submission Information Data ===== ")
process_stg_submission_information(spark)
print(" ===== Processing Question Information Data ===== ")
process_stg_question_information(spark)
print(" ===== Processing Question Topic Data ===== ")
process_stg_question_topic(spark)
print(" ===== Processing Contest Information Data ===== ")
process_stg_contest_information(spark)
print(" ===== Processing Question Daily Data ===== ")
process_stg_question_daily(spark)
print(" ===== Process Mart Submission Difficulty =====")
process_stg_mart_sub_diff(connection)
print(" ===== Process Mart Submission Topic =====")
process_stg_mart_sub_topic(connection)
print(" ===== Process Mart Submission Daily =====")
process_stg_mart_sub_daily(connection)
print(" ===== Process Mart Submission Contest ===== ")
process_stg_mart_sub_contest(connection)

connection.close()
print("---------------------------------------------------------")
