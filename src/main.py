import os
from dotenv import load_dotenv,find_dotenv
from databricks import sql
from databricks.sdk import WorkspaceClient
from databricks.connect import DatabricksSession
from databricks.sdk.core import Config, oauth_service_principal

from scripts.setup.setup import *
from scripts.pipeline.raw_to_bronze import *
from scripts.pipeline.bronze_to_silver import *
from scripts.pipeline.silver_to_gold import *

load_dotenv(find_dotenv(), override=True)

server_hostname = os.getenv("DATABRICKS_HOST")

def credential_provider():
  config = Config(
    host          = f"https://{server_hostname}",
    client_id     = os.getenv("DATABRICKS_CLIENT_ID"),
    client_secret = os.getenv("DATABRICKS_CLIENT_SECRET"))
  return oauth_service_principal(config)


# Step 1
print("---------------------------------------------------------")
print("====== STEP 1: Verify Authentication to Databricks ======")
w = WorkspaceClient()

dbutils = w.dbutils
spark = DatabricksSession.builder.serverless().getOrCreate()
user = w.current_user.me()

connection = sql.connect(
  server_hostname=os.getenv("DATABRICKS_HOST"),
  http_path= os.getenv("DATABRICKS_HTTP_PATH"),
  credentials_provider = credential_provider,
  catalog = CATALOG_NAME,
  schema = GOLD_SCHEMA,
)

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

print(" ===== Process Mart Submission Difficulty =====")
stg_mart_sub_diff(connection)

print(" ===== Process Mart Submission Topic =====")
stg_mart_sub_topic(connection)

print(" ===== Process Mart Submission Daily =====")
stg_mart_sub_daily(connection)

print(" ===== Process Mart Submission Contest ===== ")
stg_mart_sub_contest(connection)

connection.close()
print("---------------------------------------------------------")
