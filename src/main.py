from databricks.connect import DatabricksSession
from databricks.sdk import WorkspaceClient

from pipeline.raw_to_bronze import (
    load_submission_data,
    load_question_daily,
    load_contest_data,
    load_question_information_topic,
)
from pipeline.bronze_to_silver import (
    process_bts_question_infor,
    process_bts_question_topic,
    process_bts_question_daily,
    process_bts_sub_infor,
    process_bts_sub_code,
    process_bts_contest_infor,
    process_bts_contest_detail,
)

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
print("====== STEP 2: Raw to Bronze ======\n")
print(" ===== Load Submission Data =====")
load_submission_data(spark, dbutils)
print(" ===== Load Question Information | Topic Data =====")
load_question_information_topic(spark)
print(" ===== Load Daily Question Data =====")
load_question_daily(spark, dbutils)
print(" ===== Load Contest Data =====")
load_contest_data(spark, dbutils)
print("===== STEP 2 completed successfully =====")
print("---------------------------------------------------------\n")

# Step 3
print("---------------------------------------------------------")
print("====== STEP 3: Bronze to Silver ======\n")
print(" ===== Processing Question Information Data ===== ")
process_bts_question_infor(spark)
print(" ===== Processing Question Topic Data ===== ")
process_bts_question_topic(spark)
print(" ===== Processing Question Daily Data ===== ")
process_bts_question_daily(spark)
print(" ===== Processing Submission Information Data ===== ")
process_bts_sub_infor(spark)
print(" ===== Processing Submission Code Data ===== ")
process_bts_sub_code(spark)
print(" ===== Processing Contest Information Data ===== ")
process_bts_contest_infor(spark)
print(" ===== Processing Contest Detail Data ===== ")
process_bts_contest_detail(spark)
print("====== STEP 3 completed successfully =====")
print("---------------------------------------------------------\n")
