from pipeline.raw_to_bronze import (
    load_submission_data,
    load_question_daily,
    load_contest_data,
    load_question_information_topic,
)
from databricks.connect import DatabricksSession
from databricks.sdk import WorkspaceClient

# Step 1
print("====== STEP 1: Verify Authentication to Databricks ======")
w = WorkspaceClient()
dbutils = w.dbutils
spark = DatabricksSession.builder.serverless().getOrCreate()
user = w.current_user.me()
print(f"      Service Pricipal name: {user.display_name}")
print(f"      Service Pricipal id: {user.user_name}")
print("====== STEP 1 completed successfully ======\n")

# Step 2
print("====== STEP 2: Raw to Bronze ======\n")
print(" ===== Load Submission Data =====")
load_submission_data(spark, dbutils)
print(" ===== Load Question Information | Topic Data =====")
load_question_information_topic(spark)
print(" ===== Load Daily Question Data =====")
load_question_daily(spark, dbutils)
print(" ===== Load Contest Data =====")
load_contest_data(spark, dbutils)
print("===== Step 2 completed successfully =====\n")
