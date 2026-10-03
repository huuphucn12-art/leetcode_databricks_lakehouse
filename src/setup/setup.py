from src.config import *
from src.setup.bronze import *
from src.setup.silver import *
from src.setup.gold import *


def init_unity_catalog_objects(spark):
    spark.sql(f"""DROP CATALOG IF EXISTS `{CATALOG_NAME}` CASCADE""")
    spark.sql(f"""CREATE CATALOG `{CATALOG_NAME}`""")
    spark.sql(f"""CREATE SCHEMA `{CATALOG_NAME}`.`{BRONZE_SCHEMA}`""")
    spark.sql(f"""CREATE SCHEMA `{CATALOG_NAME}`.`{SILVER_SCHEMA}`""")
    spark.sql(f"""CREATE SCHEMA `{CATALOG_NAME}`.`{GOLD_SCHEMA}`""")
    spark.sql(f"""CREATE VOLUME `{CATALOG_NAME}`.`{BRONZE_SCHEMA}`.`{VOLUME_NAME}`""")
    spark.sql(f"""CREATE VOLUME `{CATALOG_NAME}`.`{SILVER_SCHEMA}`.`{VOLUME_NAME}`""")
    spark.sql(f"""CREATE VOLUME `{CATALOG_NAME}`.`{GOLD_SCHEMA}`.`{VOLUME_NAME}`""")


def init_bronze_layer(spark,dbutils):
    init_bronze_question_information(spark,dbutils)
    init_bronze_question_topic(spark,dbutils)
    init_bronze_question_daily(spark,dbutils)
    init_bronze_submission_information(spark,dbutils)
    init_bronze_submission_code(spark,dbutils)
    init_bronze_contest_infor(spark,dbutils)
    init_bronze_contest_detail(spark,dbutils)


def init_silver_layer(spark,dbutils):
    init_silver_quest_infor(spark,dbutils)
    init_silver_quest_topic(spark,dbutils)
    init_silver_quest_daily(spark,dbutils)
    init_silver_sub_infor(spark,dbutils)
    init_silver_sub_code(spark,dbutils)
    init_silver_contest_infor(spark,dbutils)
    init_silver_contest_detail(spark,dbutils)


def init_gold_layer(spark):
    init_gold_dim_question(spark)
    init_gold_dim_topic(spark)
    init_gold_dim_daily(spark)
    init_gold_dim_contest(spark)
    init_gold_fact_submission(spark)
