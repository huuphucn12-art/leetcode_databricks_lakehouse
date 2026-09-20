# Databricks notebook source
# MAGIC %md
# MAGIC ## Init Folder Path

# COMMAND ----------

# DBTITLE 1,Get define_name file
# MAGIC %load_ext autoreload
# MAGIC %reload_ext autoreload
# MAGIC %autoreload 2
# MAGIC import sys
# MAGIC from pathlib import Path
# MAGIC
# MAGIC current_dir = Path.cwd().parent
# MAGIC if str(current_dir) not in sys.path:
# MAGIC     sys.path.append(str(current_dir))

# COMMAND ----------

# DBTITLE 1,Create Category
from define_name import CATALOG_NAME,VOLUME_NAME,BRONZE_DIR,SILVER_DIR,GOLD_DIR,GOLD_SCHEMA,BRONZE_SCHEMA,SILVER_SCHEMA
spark.sql(f"""DROP CATALOG IF EXISTS `{CATALOG_NAME}` CASCADE""")
spark.sql(f"""CREATE CATALOG `{CATALOG_NAME}`""")
spark.sql(f"""CREATE SCHEMA `{CATALOG_NAME}`.`{BRONZE_SCHEMA}`""")
spark.sql(f"""CREATE SCHEMA `{CATALOG_NAME}`.`{SILVER_SCHEMA}`""")
spark.sql(f"""CREATE SCHEMA `{CATALOG_NAME}`.`{GOLD_SCHEMA}`""")
spark.sql(f"""CREATE VOLUME `{CATALOG_NAME}`.`{BRONZE_SCHEMA}`.`{VOLUME_NAME}`""")
spark.sql(f"""CREATE VOLUME `{CATALOG_NAME}`.`{SILVER_SCHEMA}`.`{VOLUME_NAME}`""")
spark.sql(f"""CREATE VOLUME `{CATALOG_NAME}`.`{GOLD_SCHEMA}`.`{VOLUME_NAME}`""")


# COMMAND ----------

# MAGIC %md
# MAGIC ## Define Bronze Schema

# COMMAND ----------

# DBTITLE 1,Submission Infor | Code
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, LongType
from delta.tables import DeltaTable
from define_name import BRONZE_DIR

# Create Folder
sub_infor_path=f"{BRONZE_DIR}sub_infor"
sub_code_path=f"{BRONZE_DIR}sub_code"
dbutils.fs.mkdirs(sub_infor_path)
dbutils.fs.mkdirs(sub_code_path)

# Define schema
sub_code_schema = StructType([
    StructField("id", LongType(), True),
    StructField("timestamp", LongType(), True),
    StructField("lang", StringType(), True),
    StructField("runtime", StringType(), True),
    StructField("memory", StringType(), True),
    StructField("code", StringType(), True),
])

sub_infor_schema = StructType([
    StructField("id", LongType(), True),
    StructField("question_id", LongType(), True),
    StructField("timestamp", LongType(), True),
    StructField("status_display", StringType(), True),
])

df_sub_code=spark.createDataFrame(data=[],schema=sub_code_schema)
df_sub_infor=spark.createDataFrame(data=[],schema=sub_infor_schema)


df_sub_code.write.format("delta").save(sub_code_path)
df_sub_infor.write.format("delta").save(sub_infor_path)

# Setting CDF
delta_sub_code=DeltaTable.forPath(spark,sub_code_path)
delta_sub_infor=DeltaTable.forPath(spark,sub_infor_path)

spark.sql(f"ALTER TABLE delta.`{sub_infor_path}` SET TBLPROPERTIES (delta.enableChangeDataFeed = true)")
spark.sql(f"ALTER TABLE delta.`{sub_code_path}` SET TBLPROPERTIES (delta.enableChangeDataFeed = true)")

# COMMAND ----------

# DBTITLE 1,Question Infor | Topic
from pyspark.sql.types import StructType, StructField, StringType, LongType, BooleanType, ArrayType
from delta.tables import DeltaTable
from define_name import BRONZE_DIR

# Create Folder
quest_topic_path = f"{BRONZE_DIR}quest_topic"
quest_infor_path = f"{BRONZE_DIR}quest_infor"
dbutils.fs.mkdirs(quest_infor_path)
dbutils.fs.mkdirs(quest_topic_path)

# Define schema
quest_topic_schema = StructType([
    StructField("questionId", StringType(), True),
    StructField("topicTags", ArrayType(StringType()), True),
])

quest_infor_schema = StructType([
    StructField("categoryTile", StringType(), True),
    StructField("difficulty", StringType(), True),
    StructField("dislikes", LongType(), True),
    StructField("isPaidOnly", BooleanType(), True),
    StructField("likes", LongType(), True),
    StructField("questionFrontendId", StringType(), True),
    StructField("questionId", StringType(), True),
    StructField("title", StringType(), True),
    StructField("titleSlug", StringType(), True),
    StructField("total_ac", LongType(), True),
    StructField("total_submitted", LongType(), True),
])

df_quest_topic = spark.createDataFrame(data=[], schema=quest_topic_schema)
df_quest_infor = spark.createDataFrame(data=[], schema=quest_infor_schema)

df_quest_topic.write.format("delta").save(quest_topic_path)
df_quest_infor.write.format("delta").save(quest_infor_path)

# COMMAND ----------

# DBTITLE 1,Question Daily
from pyspark.sql.types import StructType, StructField, StringType, LongType, BooleanType, ArrayType
from delta.tables import DeltaTable
from define_name import BRONZE_DIR

# Create Folder
quest_daily_path = f"{BRONZE_DIR}quest_daily"
dbutils.fs.mkdirs(quest_daily_path)

# Define Schema
quest_daily_schema = StructType([
    StructField("date", StringType(), True),
    StructField("year",LongType(),True),
    StructField("questionId", StringType(), True),
    StructField("title", StringType(), True)
])
df_quest_daily = spark.createDataFrame(data=[], schema=quest_daily_schema)
df_quest_daily.write.format("delta").partitionBy("year").save(quest_daily_path)

# Setting CDF
delta_quest_daily = DeltaTable.forPath(spark, quest_daily_path)
spark.sql(f"ALTER TABLE delta.`{quest_daily_path}` SET TBLPROPERTIES (delta.enableChangeDataFeed = true)")



# COMMAND ----------

# DBTITLE 1,Contest Infor | Detail
from pyspark.sql.types import StructType, StructField, StringType, LongType, ArrayType, MapType
from delta.tables import DeltaTable
from define_name import BRONZE_DIR

# Create Folder
contest_infor_path = f"{BRONZE_DIR}contest_infor"
contest_detail_path = f"{BRONZE_DIR}contest_detail"
dbutils.fs.mkdirs(contest_infor_path)
dbutils.fs.mkdirs(contest_detail_path)

# Define schema
contest_infor_schema = StructType([
    StructField("startTime", LongType(), True),
    StructField("title", StringType(), True),
    StructField("titleSlug", StringType(), True),
])

contest_detail_schema = StructType([
    StructField("questions", ArrayType(MapType(StringType(), StringType(), True)), True),
    StructField("titleSlug", StringType(), True),
])

df_contest_infor = spark.createDataFrame(data=[], schema=contest_infor_schema)
df_contest_detail = spark.createDataFrame(data=[], schema=contest_detail_schema)

df_contest_infor.write.format("delta").save(contest_infor_path)
df_contest_detail.write.format("delta").save(contest_detail_path)

# Setting CDF
delta_contest_infor = DeltaTable.forPath(spark, contest_infor_path)
delta_contest_detail = DeltaTable.forPath(spark, contest_detail_path)

spark.sql(f"ALTER TABLE delta.`{contest_infor_path}` SET TBLPROPERTIES (delta.enableChangeDataFeed = true)")
spark.sql(f"ALTER TABLE delta.`{contest_detail_path}` SET TBLPROPERTIES (delta.enableChangeDataFeed = true)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Define Silver Schema 

# COMMAND ----------

# DBTITLE 1,Question infor | topic
from define_name import SILVER_DIR
from pyspark.sql.types import StructField, StructType, StringType, IntegerType,BooleanType,DateType,LongType

# Create Folder
silver_quest_infor_path=f"{SILVER_DIR}quest_infor"
silver_quest_topic_path=f"{SILVER_DIR}quest_topic"
dbutils.fs.mkdirs(silver_quest_infor_path)
dbutils.fs.mkdirs(silver_quest_topic_path)

# Define Schema
quest_infor_schema=StructType([
    StructField("question_id", IntegerType(),False),
    StructField("question_frontend_id", IntegerType(), False),
    StructField("question_title", StringType(), False),
    StructField("question_title_slug", StringType(), False),
    StructField("category_title",StringType(),False),
    StructField("difficulty", StringType(), False),
    StructField("is_premium", BooleanType(), False),
    StructField("likes", LongType(), True),
    StructField("dislikes", LongType(), True),
    StructField("total_accepted", LongType(), True),
    StructField("total_submitted", LongType(), True)
])
quest_topic_schema=StructType([
    StructField("question_id", IntegerType(), False),
    StructField("topic_tag", StringType(), False)
])

df_silver_quest_infor = spark.createDataFrame(data=[], schema=quest_infor_schema)
df_silver_quest_topic = spark.createDataFrame(data=[], schema=quest_topic_schema)
df_silver_quest_infor.write.format("delta").mode("overwrite").save(silver_quest_infor_path)
df_silver_quest_topic.write.format("delta").mode("overwrite").save(silver_quest_topic_path)


# COMMAND ----------

# DBTITLE 1,Question Daily
from define_name import SILVER_DIR
from pyspark.sql.types import StructField, StructType, StringType, IntegerType,BooleanType,DateType

# Create Folder
silver_quest_daily_path=f"{SILVER_DIR}quest_daily"
dbutils.fs.mkdirs(silver_quest_daily_path)

# Define Schema
quest_daily_schema=StructType([
    StructField("question_id", IntegerType(), False),
    StructField("question_title", StringType(), False),
    StructField("date",DateType(),False),
    StructField("year", LongType(),False)
])
df_silver_quest_daily = spark.createDataFrame(data=[], schema=quest_daily_schema)
df_silver_quest_daily.write.format("delta").partitionBy("year").mode("overwrite").save(silver_quest_daily_path)

# Set CDF
spark.sql(f"ALTER TABLE delta.`{silver_quest_daily_path}` SET TBLPROPERTIES (delta.enableChangeDataFeed = true)")


# COMMAND ----------

# DBTITLE 1,Submission Code | Infor
from define_name import SILVER_DIR
from pyspark.sql.types import StructField, StructType, StringType, IntegerType, LongType,BooleanType,DateType

# Create Folder
silver_sub_infor_path=f"{SILVER_DIR}sub_infor"
silver_sub_code_path=f"{SILVER_DIR}sub_code"
dbutils.fs.mkdirs(silver_sub_infor_path)
dbutils.fs.mkdirs(silver_sub_code_path)

# Define Schema
sub_infor_schema=StructType([
    StructField("sub_id", LongType(), False),
    StructField("question_id", IntegerType(), False),
    StructField("sub_date", DateType(),False),
    StructField("timestamp", StringType(), True),
    StructField("status_display", StringType(), False)
])
sub_code_schema=StructType([
    StructField("sub_id", LongType(), False),
    StructField("language", StringType(), False),
    StructField("runtime", StringType(), False),
    StructField("memory", StringType(), False),
    StructField("code", StringType(), False),
])
df_silver_sub_infor = spark.createDataFrame(data=[], schema=sub_infor_schema)
df_silver_sub_code = spark.createDataFrame(data=[], schema=sub_code_schema)
df_silver_sub_infor.write.format("delta").mode("overwrite").save(silver_sub_infor_path)
df_silver_sub_code.write.format("delta").mode("overwrite").save(silver_sub_code_path)

# Set CDF
spark.sql(f"ALTER TABLE delta.`{silver_sub_infor_path}` SET TBLPROPERTIES (delta.enableChangeDataFeed = true)")
spark.sql(f"ALTER TABLE delta.`{silver_sub_code_path}` SET TBLPROPERTIES (delta.enableChangeDataFeed = true)")



# COMMAND ----------

# DBTITLE 1,Contest
from define_name import SILVER_DIR
from pyspark.sql.types import StructField, StructType, StringType, IntegerType,DateType

# Create Folder
silver_contest_infor_path=f"{SILVER_DIR}contest_infor"
silver_contest_detail_path=f"{SILVER_DIR}contest_detail"
dbutils.fs.mkdirs(silver_contest_infor_path)
dbutils.fs.mkdirs(silver_contest_detail_path)

# Define Schema
contest_infor_schema = StructType([
    StructField("contest_id",StringType(),False),
    StructField("contest_title", StringType(), False),
    StructField("date",DateType(),False),
    StructField("start_time", StringType(), False)
])

contest_detail_schema = StructType([
    StructField("contest_id", StringType(), False),
    StructField("question_id", IntegerType(), False),
    StructField("credit", IntegerType(), False),
    StructField("question_title_slug",StringType(),False)
])
df_silver_contest_infor = spark.createDataFrame(data=[], schema=contest_infor_schema)
df_silver_contest_detail = spark.createDataFrame(data=[], schema=contest_detail_schema)

df_silver_contest_infor.write.format("delta").mode("overwrite").save(silver_contest_infor_path)
df_silver_contest_detail.write.format("delta").mode("overwrite").save(silver_contest_detail_path)

# Set CDF
spark.sql(f"ALTER TABLE delta.`{silver_contest_infor_path}` SET TBLPROPERTIES (delta.enableChangeDataFeed = true)")
spark.sql(f"ALTER TABLE delta.`{silver_contest_detail_path}` SET TBLPROPERTIES (delta.enableChangeDataFeed = true)")


# COMMAND ----------

# MAGIC %md
# MAGIC ## Define Gold Schema

# COMMAND ----------

# DBTITLE 1,fact_submission
from pyspark.sql.types import StructType, StructField, LongType, IntegerType, DateType, StringType
from define_name import GOLD_DIR, CATALOG_NAME

fact_submission_path=f"{GOLD_DIR}fact_submission"

fact_submission_schema = StructType([
    StructField("sub_id", LongType(), True),
    StructField("question_id", IntegerType(), True),
    StructField("sub_date", DateType(), True),
    StructField("timestamp", StringType(), True),
    StructField("status_display", StringType(), True),
    StructField("language", StringType(), True),
    StructField("runtime", StringType(), True),
    StructField("memory", StringType(), True),
    StructField("code", StringType(), True)
])

fact_submission = spark.createDataFrame(data=[], schema=fact_submission_schema)
fact_submission.write.format("delta")\
            .save(fact_submission_path)

spark.sql(f"CREATE OR REPLACE VIEW {CATALOG_NAME}.gold.fact_submission AS SELECT * FROM delta.`{fact_submission_path}`")


# COMMAND ----------

# DBTITLE 1,dim_topic
from pyspark.sql.types import StructType, StructField, IntegerType, StringType
from define_name import GOLD_DIR,CATALOG_NAME

dim_topic_path=f"{GOLD_DIR}dim_topic"
dim_topic_schema = StructType([
    StructField("question_id",IntegerType(),True),
    StructField("topic_tag",StringType(),True)
])

dim_topic = spark.createDataFrame(data=[], schema=dim_topic_schema)
dim_topic.write.format("delta")\
            .mode("overwrite")\
            .save(dim_topic_path)
spark.sql(f"CREATE OR REPLACE VIEW {CATALOG_NAME}.gold.dim_topic AS SELECT * FROM delta.`{dim_topic_path}`")


# COMMAND ----------

# DBTITLE 1,dim_daily
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, DateType, BooleanType
from define_name import GOLD_DIR,CATALOG_NAME

dim_daily_path = f"{GOLD_DIR}dim_daily"

dim_daily_schema = StructType([
    StructField("question_id", IntegerType(), True),
    StructField("question_title", StringType(), True),
    StructField("date", DateType(), True),
    StructField("difficulty", StringType(), True),
    StructField("is_daily", BooleanType(), False)
])

dim_daily = spark.createDataFrame(data=[], schema=dim_daily_schema)
dim_daily.write.format("delta")\
            .mode("overwrite")\
            .save(dim_daily_path)
spark.sql(f"CREATE OR REPLACE VIEW {CATALOG_NAME}.gold.dim_daily AS SELECT * FROM delta.`{dim_daily_path}`")


# COMMAND ----------

# DBTITLE 1,dim_contest
from pyspark.sql.types import StructType, StructField, StringType, IntegerType
from define_name import GOLD_DIR,CATALOG_NAME

dim_contest_path = f"{GOLD_DIR}dim_contest"
dim_contest_schema = StructType([
    StructField("contest_id", StringType(), True),
    StructField("contest_title", StringType(), True),
    StructField("start_time", StringType(), True),
    StructField("question_id", IntegerType(), True),
    StructField("question_title", StringType(), True),
    StructField("difficulty", StringType(), True),
    StructField("credit", IntegerType(), True)
])

dim_contest = spark.createDataFrame(data=[], schema=dim_contest_schema)
dim_contest.write.format("delta")\
            .mode("overwrite")\
            .save(dim_contest_path)

spark.sql(f"CREATE OR REPLACE VIEW {CATALOG_NAME}.gold.dim_contest AS SELECT * FROM delta.`{dim_contest_path}`")


# COMMAND ----------

# DBTITLE 1,dim_question
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, LongType
from define_name import GOLD_DIR,CATALOG_NAME

dim_question_path = f"{GOLD_DIR}dim_question"
dim_question_schema = StructType([
    StructField("question_id", IntegerType(), True),
    StructField("question_frontend_id", IntegerType(), True),
    StructField("question_title", StringType(), True),
    StructField("category_title", StringType(), True),
    StructField("difficulty", StringType(), True),
    StructField("likes", LongType(), True),
    StructField("dislikes", LongType(), True),
    StructField("total_accepted", LongType(), True),
    StructField("total_submitted", LongType(), True)
])

dim_question = spark.createDataFrame(data=[], schema=dim_question_schema)
dim_question.write.format("delta")\
            .mode("append")\
            .save(dim_question_path)
spark.sql(f"CREATE OR REPLACE VIEW {CATALOG_NAME}.gold.dim_question AS SELECT * FROM delta.`{dim_question_path}`")
