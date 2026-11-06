from src.utility.config import *

from src.scripts.setup.init import *
from src.scripts.setup.bronze import *
from src.scripts.setup.silver import *
from src.scripts.setup.gold import *

from src.scripts.pipeline.raw_to_bronze import *
from src.scripts.pipeline.bronze_to_silver import *
from src.scripts.pipeline.silver_to_gold import *

# Step 1
print("---------------------------------------------------------")
print("====== STEP 1: Verify Authentication to Databricks ======")
dbutils, spark, user, connection = init_databricks_connections()
session = init_session_request()
print("====== STEP 1 completed successfully ======")
print("---------------------------------------------------------\n")

# Step 2
print("---------------------------------------------------------")
print("====== STEP 2: Setup Objects ======\n")
print(" ===== Init Unity Catalog Objects =====")
init_unity_catalog_objects(spark)
print("====== STEP 2 completed successfully ======")
print("---------------------------------------------------------\n")


# Step 3
print("---------------------------------------------------------")
print("====== STEP 3: Raw to Bronze ======\n")
print(" ===== Load Submission Data =====")
process_rtb_submission_information(spark, dbutils, session)
print(" ===== Load Question Information Data =====")
process_rtb_question_information(spark, dbutils, session)
print(" ===== Load Question Topic Data =====")
process_rtb_question_topic(spark, dbutils, session)
print(" ===== Load Daily Question Data =====")
process_rtb_question_daily(spark, dbutils, session)
print(" ===== Load Contest Data =====")
process_rtb_contest_information(spark, dbutils, session)
print("===== STEP 3 completed successfully =====")
print("---------------------------------------------------------\n")

# Step 4
print("---------------------------------------------------------")
print("====== STEP 4: Bronze to Silver ======\n")
print(" ===== Processing Question Information Data ===== ")
process_bts_question_information(spark)
print(" ===== Processing Question Topic Data ===== ")
process_bts_question_topic(spark)
print(" ===== Processing Question Daily Data ===== ")
process_bts_question_daily(spark)
print(" ===== Processing Submission Information Data ===== ")
process_bts_submission_information(spark)
print(" ===== Processing Contest Information Data ===== ")
process_bts_contest_information(spark)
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
