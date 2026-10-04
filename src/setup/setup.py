from src.config import *
from src.setup.bronze import *
from src.setup.silver import *
from src.setup.gold import *


def init_unity_catalog_objects(spark):
    
    spark.sql(f"""DROP CATALOG IF EXISTS `{CATALOG_NAME}` CASCADE""")
    spark.sql(f"""CREATE CATALOG IF NOT EXISTS `{CATALOG_NAME}`""")
    spark.sql(f"""CREATE SCHEMA IF NOT EXISTS `{CATALOG_NAME}`.`{BRONZE_SCHEMA}`""")
    spark.sql(f"""CREATE SCHEMA IF NOT EXISTS `{CATALOG_NAME}`.`{SILVER_SCHEMA}`""")
    spark.sql(f"""CREATE SCHEMA IF NOT EXISTS `{CATALOG_NAME}`.`{GOLD_SCHEMA}`""")
    spark.sql(f"""CREATE VOLUME IF NOT EXISTS `{CATALOG_NAME}`.`{BRONZE_SCHEMA}`.`{VOLUME_NAME}`""")
    spark.sql(f"""CREATE VOLUME IF NOT EXISTS `{CATALOG_NAME}`.`{SILVER_SCHEMA}`.`{VOLUME_NAME}`""")
    spark.sql(f"""CREATE VOLUME IF NOT EXISTS `{CATALOG_NAME}`.`{GOLD_SCHEMA}`.`{VOLUME_NAME}`""")
    spark.sql(f"GRANT ALL PRIVILEGES ON CATALOG {CATALOG_NAME} TO `{USER_EMAIL}`;")

    print("   --- Create unity catalog objects successfully ---")
    
def init_bronze_layer(spark):
    init_bronze_question_information(spark)
    init_bronze_question_topic(spark)
    init_bronze_question_daily(spark)
    init_bronze_submission_information(spark)
    init_bronze_contest_information(spark)


def init_silver_layer(spark):
    init_silver_question_information(spark)
    init_silver_question_topic(spark)
    init_silver_question_daily(spark)
    init_silver_submission_information(spark)
    init_silver_contest_information(spark)


def init_gold_layer(spark):
    init_gold_dim_question(spark)
    init_gold_dim_topic(spark)
    init_gold_dim_daily(spark)
    init_gold_dim_contest(spark)
    init_gold_dim_submission(spark)
