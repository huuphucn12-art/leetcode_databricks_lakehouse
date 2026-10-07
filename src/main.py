from dotenv import load_dotenv,find_dotenv
from databricks.connect import DatabricksSession
from databricks.sdk import WorkspaceClient

from src.setup.setup import *
from pipeline.raw_to_bronze import *
from pipeline.bronze_to_silver import *
from pipeline.silver_to_gold import *
load_dotenv(find_dotenv())
# Step 1
print("---------------------------------------------------------")
print("====== STEP 1: Verify Authentication to Databricks ======")
w = WorkspaceClient()
dbutils = w.dbutils
spark = DatabricksSession.builder.serverless().getOrCreate()
user = w.current_user.me()
print(f"      Service Pricipal name: {user.display_name}")
print(f"      Service Pricipal id: {user.user_name}")
print("====== STEP 1 completed successfully ======")
print("---------------------------------------------------------\n")

# Step 2
print("---------------------------------------------------------")
print("====== STEP 2: Setup Objects ======\n")
print(" ===== Init Unity Catalog Objects =====")
init_unity_catalog_objects(spark)
print(" ===== Init Bronze Layer =====")
init_bronze_layer(spark)
print(" ===== Init Silver Layer =====")
init_silver_layer(spark)
print(" ===== Init Gold Layer =====")
init_gold_layer(spark)
print("====== STEP 2 completed successfully ======")
print("---------------------------------------------------------\n")


# Step 3
print("---------------------------------------------------------")
print("====== STEP 3: Raw to Bronze ======\n")
print(" ===== Load Submission Data =====")
load_submission_data(spark, dbutils)
print(" ===== Load Question Information | Topic Data =====")
load_question_information_topic(spark)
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
stg_submission_information(spark)

print(" ===== Processing Question Information Data ===== ")
stg_question_information(spark)

print(" ===== Processing Question Topic Data ===== ")
stg_question_topic(spark)

print(" ===== Processing Contest Information Data ===== ")
stg_contest_information(spark)

print(" ===== Processing Question Daily Data ===== ")
stg_question_daily(spark)

print("---------------------------------------------------------")
