# Databricks notebook source
# MAGIC %md
# MAGIC ## Initial

# COMMAND ----------

# DBTITLE 1,Import file define
# MAGIC %reload_ext autoreload
# MAGIC %autoreload 2
# MAGIC import sys
# MAGIC from pathlib import Path
# MAGIC
# MAGIC current_dir = Path.cwd().parent
# MAGIC if str(current_dir) not in sys.path:
# MAGIC     sys.path.append(str(current_dir))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Question Process
# MAGIC

# COMMAND ----------

# DBTITLE 1,Question Information
from pyspark.sql.functions import col,trim,when
from delta.tables import DeltaTable
from define_name import BRONZE_DIR,SILVER_DIR

quest_infor_path=f"{BRONZE_DIR}quest_infor"

# Read Update data
delta_quest_infor=DeltaTable.forPath(spark,quest_infor_path)
version_latest=delta_quest_infor.history(1).select("version").collect()[0][0]
df_bronze_quest_infor=spark.read.format("delta")\
    .load(quest_infor_path)

# Transform 
df_update_quest_infor=df_bronze_quest_infor.withColumn("difficulty",trim(col("difficulty")))\
                    .withColumn("difficulty", when(col("difficulty").isin(["Easy","Hard","Medium"]),col("difficulty"))\
                                            .otherwise("Unknown"))\
                    .withColumn("dislikes",when(col("dislikes")<0,0).otherwise(col("dislikes")))\
                    .withColumn("likes",when(col("likes")<0,0).otherwise(col("likes")))\
                    .withColumn("questionFrontendId",trim(col("questionFrontendId")).cast("integer"))\
                    .withColumn("questionId",trim(col("questionId")).cast("integer"))\
                    .withColumn("title",trim(col("title")))\
                    .withColumn("titleSlug",trim(col("titleSlug")))\
                    .withColumn("total_ac",when(col("total_ac")<0,0).otherwise(col("total_ac")))\
                    .withColumn("total_submitted",when(col("total_submitted")<0,0).otherwise(col("total_submitted")))\
                    .withColumn("categoryTile",trim(col("categoryTile")))\
                    .withColumnRenamed("questionFrontendId", "question_frontend_id")\
                    .withColumnRenamed("questionId", "question_id")\
                    .withColumnRenamed("titleSlug", "question_title_slug")\
                    .withColumnRenamed("total_ac", "total_accepted")\
                    .withColumnRenamed("isPaidOnly", "is_premium")\
                    .withColumnRenamed("categoryTile","category_title")\
                    .withColumnRenamed("title","question_title")
# Full load Data
df_update_quest_infor.write.format("delta")\
                    .mode("overwrite")\
                    .save(f"{SILVER_DIR}quest_infor")

# COMMAND ----------

# DBTITLE 1,Question Topic
from pyspark.sql.functions import col,trim,explode_outer
from delta.tables import DeltaTable
from define_name import BRONZE_DIR,SILVER_DIR

# Read file 
delta_quest_topic=DeltaTable.forPath(spark,f"{BRONZE_DIR}quest_topic")
df_bronze_quest_topic=spark.read.format("delta")\
    .load(f"{BRONZE_DIR}quest_topic")

# Transform Data
df_update_quest_topic=df_bronze_quest_topic.withColumn("questionId",col("questionId").cast("integer"))\
                    .withColumn("topicTags",explode_outer(col("topicTags")))\
                    .withColumn("topicTags",trim(col("topicTags")))\
                    .withColumnRenamed("questionId","question_id")\
                    .withColumnRenamed("topicTags","topic_tag")\
                    .select("question_id","topic_tag")

# Full load data
df_update_quest_topic.write.format('delta')\
                    .mode("overwrite")\
                    .save(f"{SILVER_DIR}quest_topic")

# COMMAND ----------

# DBTITLE 1,Question Daily
from pyspark.sql.functions import col, trim
from delta.tables import DeltaTable
from define_name import BRONZE_DIR, SILVER_DIR

# Read File
delta_quest_daily = DeltaTable.forPath(spark, f"{BRONZE_DIR}quest_daily")
version_latest = delta_quest_daily.history(1).select("version").collect()[0][0]
df_bronze_quest_daily = (
    spark.read.format("delta")
    .option("readChangeFeed", "true")
    .option("startingVersion", version_latest)
    .load(f"{BRONZE_DIR}quest_daily")
)

# Transform Data
df_update_quest_daily = df_bronze_quest_daily.withColumn("questionId", trim(col("questionId")).cast("integer"))\
            .withColumn("title", trim(col("title")))\
            .withColumn("date", trim(col("date")).cast("date"))\
            .withColumnRenamed("questionId", "question_id")\
            .withColumnRenamed("title", "question_title")


# Merge
delta_silver_quest_daily = DeltaTable.forPath(spark, f"{SILVER_DIR}quest_daily")

delta_silver_quest_daily.alias("target").merge(
    source=df_update_quest_daily.alias("source"), condition="target.date = source.date"
).whenNotMatchedInsert(
    values={
        "question_id": "source.question_id",
        "question_title": "source.question_title",
        "date": "source.date",
        "year": "source.year"
    }
)\
.execute()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Submission Process
# MAGIC

# COMMAND ----------

# DBTITLE 1,Submission Information
from pyspark.sql.functions import col,trim,from_unixtime,to_date,lag,unix_timestamp,when
from pyspark.sql import Window
from delta.tables import DeltaTable
from define_name import BRONZE_DIR,SILVER_DIR

# Read File
delta_sub_infor = DeltaTable.forPath(spark,f"{BRONZE_DIR}sub_infor")
version_latest = delta_sub_infor.history(1).select("version").collect()[0][0]
df_bronze_sub_infor = spark.read.format("delta")\
    .option("readChangeFeed","true")\
    .option("startingVersion",version_latest)\
    .load(f"{BRONZE_DIR}sub_infor")

# Transform Data
win_pre=Window.partitionBy("question_id").orderBy("timestamp")

df_update_sub_infor=df_bronze_sub_infor.withColumn("status_display",trim(col("status_display")))\
                                        .withColumnRenamed("id","sub_id")\
                                        .withColumn("timestamp",from_unixtime(col("timestamp")))\
                                        .withColumn("date",to_date(col("timestamp")))\
                                        .withColumnRenamed("date","sub_date")

df_update_sub_infor=df_update_sub_infor.withColumn("pre_time",lag("timestamp").over(win_pre))\
                                        .withColumn("pre_status",lag("status_display").over(win_pre))\
                                        .withColumn("flag",when((
                                                (col("status_display") == "Accepted") & 
                                                (col("pre_status") == "Accepted") & 
                                                ((unix_timestamp(col("timestamp")) - unix_timestamp(col("pre_time"))) <= 60)
                                            ),1
                                        ).otherwise(0))\
                                        .where(col("flag")==0).select("sub_id","question_id","timestamp","status_display","sub_date")

# Merge Data
delta_silver_sub_infor = DeltaTable.forPath(spark, f"{SILVER_DIR}sub_infor")

delta_silver_sub_infor.alias("target")\
    .merge(
        source=df_update_sub_infor.alias("source"),
        condition="target.sub_id = source.sub_id"
    )\
    .whenNotMatchedInsert(values={
        "sub_id": "source.sub_id",
        "question_id": "source.question_id",
        "sub_date": "source.sub_date",
        "timestamp": "source.timestamp",
        "status_display": "source.status_display"
    })\
    .execute()


# COMMAND ----------

# DBTITLE 1,Submission Code
from pyspark.sql.functions import col,trim
from delta.tables import DeltaTable
from define_name import BRONZE_DIR,SILVER_DIR

# Read File
delta_sub_code=DeltaTable.forPath(spark,f"{BRONZE_DIR}sub_code")
version_latest=delta_sub_code.history(1).select("version").collect()[0][0]
df_bronze_sub_code=spark.read.format("delta")\
    .option("readChangeFeed","true")\
    .option("startingVersion",version_latest)\
    .load(f"{BRONZE_DIR}sub_code")

version_latest_sub_infor=delta_silver_sub_infor.history(1).select("version").collect()[0][0]
df_update_silver_sub_infor=spark.read.format("delta")\
    .option("readChangeFeed","true")\
    .option("startingVersion",version_latest_sub_infor)\
    .load(f"{SILVER_DIR}sub_infor")


df_bronze_sub_code=df_update_silver_sub_infor.alias("i").select("sub_id")\
    .join(df_bronze_sub_code.alias("c"),col("i.sub_id")==col("c.id"),"inner")\
    .select("c.id","c.lang","c.memory","c.runtime","c.code")

# Transform Data
df_update_sub_code=df_bronze_sub_code.withColumn("lang",trim(col("lang")))\
                                    .withColumn("memory",trim(col("memory")))\
                                    .withColumn("runtime",trim(col("runtime")))\
                                    .withColumnRenamed("id","sub_id")\
                                    .withColumnRenamed("lang","language")

# Merge Data
delta_silver_sub_code = DeltaTable.forPath(spark, f"{SILVER_DIR}sub_code")

delta_silver_sub_code.alias("target")\
    .merge(
        source=df_update_sub_code.alias("source"),
        condition="target.sub_id = source.sub_id"
    )\
    .whenNotMatchedInsert(values={
        "sub_id": "source.sub_id",
        "language": "source.language",
        "runtime": "source.runtime",
        "memory": "source.memory",
        "code": "source.code"
    })\
    .execute()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Contest Process
# MAGIC

# COMMAND ----------

# DBTITLE 1,Contest Information
from pyspark.sql.functions import col,trim,from_unixtime,to_date,row_number
from pyspark.sql import Window
from delta.tables import DeltaTable
from define_name import BRONZE_DIR,SILVER_DIR

# Read File
delta_contest_infor=DeltaTable.forPath(spark,f"{BRONZE_DIR}contest_infor")
version_latest=delta_contest_infor.history(1).select("version").collect()[0][0]
df_bronze_contest_infor=spark.read.format("delta")\
    .option("readChangeFeed","true")\
    .option("startingVersion",version_latest)\
    .load(f"{BRONZE_DIR}contest_infor")
# Transform Data
df_update_contest_infor=df_bronze_contest_infor.withColumn("title",trim(col("title")))\
                                    .withColumn("startTime",from_unixtime(col("startTime")))\
                                    .withColumn("date",to_date(col("startTime")))\
                                    .withColumn("titleSlug",trim(col("titleSlug")))\
                                    .withColumnRenamed("titleSlug","contest_id")\
                                    .withColumnRenamed("startTime","start_time")\
                                    .withColumnRenamed("title","contest_title")
# Merge Data
delta_silver_contest_infor = DeltaTable.forPath(spark, f"{SILVER_DIR}contest_infor")

delta_silver_contest_infor.alias("target")\
    .merge(
        source=df_update_contest_infor.alias("source"),
        condition="target.contest_id = source.contest_id"
    )\
    .whenNotMatchedInsert(values={
        "contest_id": "source.contest_id",
        "contest_title": "source.contest_title",
        "date": "source.date",
        "start_time": "source.start_time"
    })\
    .execute()

# COMMAND ----------

# DBTITLE 1,Contest Detail
from pyspark.sql.functions import col,trim,explode_outer
from delta.tables import DeltaTable
from define_name import BRONZE_DIR,SILVER_DIR
# Read File
delta_contest_detail=DeltaTable.forPath(spark,f"{BRONZE_DIR}contest_detail")
version_latest=delta_contest_detail.history(1).select("version").collect()[0][0]
df_bronze_contest_detail=spark.read.format("delta")\
    .option("readChangeFeed","true")\
    .option("startingVersion",version_latest)\
    .load(f"{BRONZE_DIR}contest_detail")
# Transform Data 
df_update_contest_detail = df_bronze_contest_detail.withColumn("titleSlug",trim(col("titleSlug")))\
                                .withColumnRenamed("titleSlug","contest_id")\
                                .withColumn("questions",explode_outer(col("questions")))\
                                .withColumn("question_id",trim(col("questions")["question_id"]).cast("integer"))\
                                .withColumn("credit",trim(col("questions")["credit"]).cast("integer"))\
                                .withColumn("title_slug",trim(col("questions")["titleSlug"]))\
                                .withColumnRenamed("title_slug","question_title_slug")\
                                .select(col("contest_id"),col("question_id"),col("credit"),col("question_title_slug"))

# Merge Data
delta_silver_contest_detail = DeltaTable.forPath(spark, f"{SILVER_DIR}contest_detail")

delta_silver_contest_detail.alias("target")\
    .merge(
        source=df_update_contest_detail.alias("source"),
        condition="target.contest_id = source.contest_id"
    )\
    .whenNotMatchedInsert(values={
        "contest_id":"source.contest_id",
        "question_id": "source.question_id",
        "credit": "source.credit",
        "question_title_slug": "source.question_title_slug"
    })\
    .execute()