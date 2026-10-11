from src.config import *
from src.scripts.setup.bronze import *
from src.scripts.setup.silver import *
from src.scripts.setup.gold import *

def init_unity_catalog_objects(spark,w):
    try:
        w.catalogs.get(name={CATALOG_NAME})
        print(f"   --- Catalog {CATALOG_NAME} is available ---")
        return 
    except:
        print(f"   --- Catalog {CATALOG_NAME} is not available ---")
        print(f"   --- Process init unity catalog objects ---")

        spark.sql(f"""CREATE CATALOG IF NOT EXISTS `{CATALOG_NAME}`""")
        spark.sql(f"GRANT ALL PRIVILEGES ON CATALOG {CATALOG_NAME} TO `{USER_EMAIL}`;")

        spark.sql(f"""CREATE SCHEMA IF NOT EXISTS `{CATALOG_NAME}`.`{BRONZE_SCHEMA}`""")
        spark.sql(f"""CREATE SCHEMA IF NOT EXISTS `{CATALOG_NAME}`.`{SILVER_SCHEMA}`""")
        spark.sql(f"""CREATE SCHEMA IF NOT EXISTS `{CATALOG_NAME}`.`{GOLD_SCHEMA}`""")
        spark.sql(f"""CREATE VOLUME IF NOT EXISTS `{CATALOG_NAME}`.`{BRONZE_SCHEMA}`.`{VOLUME_NAME}`""")
        spark.sql(f"""CREATE VOLUME IF NOT EXISTS `{CATALOG_NAME}`.`{SILVER_SCHEMA}`.`{VOLUME_NAME}`""")
        spark.sql(f"""CREATE VOLUME IF NOT EXISTS `{CATALOG_NAME}`.`{GOLD_SCHEMA}`.`{VOLUME_NAME}`""")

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
        return