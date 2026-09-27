# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# DBTITLE 1,Constant Parameter
# MAGIC %reload_ext autoreload
# MAGIC %autoreload 2

# COMMAND ----------

# DBTITLE 1,dim_question
from src.config import SILVER_DIR, GOLD_DIR
from pyspark.sql.functions import col
from delta.tables import DeltaTable
# Read File
df_silver_quest_infor=spark.read.format("delta")\
                            .load(f"{SILVER_DIR}quest_infor")
# Dim question dataframe
dim_question_df=df_silver_quest_infor.select("question_id",
                                            "question_frontend_id",
                                            "question_title",
                                            "category_title",
                                            "difficulty",
                                            "likes",
                                            "dislikes",
                                            "total_accepted",
                                            "total_submitted")
# Write dataframe 
dim_question_df.write.format("delta").mode("overwrite")\
                    .save(f"{GOLD_DIR}dim_question")

# COMMAND ----------

# DBTITLE 1,dim_topic
from pyspark.sql.functions import col,lit
from delta.tables import DeltaTable
from src.config import SILVER_DIR, GOLD_DIR

silver_quest_topic_path=f"{SILVER_DIR}quest_topic"
gold_dim_topic_path=f"{GOLD_DIR}dim_topic"

# Read file
df_silver_quest_topic=spark.read.format("delta")\
    .load(silver_quest_topic_path)

# Update data
dim_topic=df_silver_quest_topic.select("question_id","topic_tag")

# Write
dim_topic.write.format("delta").mode("overwrite").save(gold_dim_topic_path)


# COMMAND ----------

# DBTITLE 1,fact_submission
from pyspark.sql.functions import col,year
from delta.tables import DeltaTable
from src.config import SILVER_DIR, GOLD_DIR

silver_infor_path=f"{SILVER_DIR}sub_infor"
silver_code_path=f"{SILVER_DIR}sub_code"
gold_fact_submission_path=f"{GOLD_DIR}fact_submission"

# Read file
delta_silver_sub_infor=DeltaTable.forPath(spark,silver_infor_path)
delta_silver_sub_code=DeltaTable.forPath(spark,silver_code_path)

version_sub_infor=delta_silver_sub_infor.history(1).collect()[0][0]
version_sub_code=delta_silver_sub_code.history(1).collect()[0][0]

df_silver_sub_infor=spark.read.format("delta")\
    .option("readChangeFeed","true")\
    .option("startingVersion",version_sub_infor)\
    .load(silver_infor_path)
df_silver_sub_code=spark.read.format("delta")\
    .option("readChangeFeed","true")\
    .option("startingVersion",version_sub_code)\
    .load(silver_code_path)
# Update data dataframe
update_fact_submission=df_silver_sub_infor.alias("si").join(df_silver_sub_code.alias("sc"),"sub_id","inner")\
                .select("si.sub_id",
                        "si.question_id",
                        "si.sub_date",
                        "si.timestamp",
                        "si.status_display",
                        "sc.language",
                        "sc.runtime",
                        "sc.memory",
                        "sc.code")

# Merge
fact_submission=DeltaTable.forPath(spark,gold_fact_submission_path)

fact_submission.alias("target").merge(
        source=update_fact_submission.alias("source"),
        condition="target.sub_id = source.sub_id"
)\
.whenNotMatchedInsert(values={
    "sub_id": "source.sub_id",
    "question_id": "source.question_id",
    "sub_date": "source.sub_date",
    "timestamp": "source.timestamp",
    "status_display": "source.status_display",
    "language": "source.language",
    "runtime": "source.runtime",
    "memory": "source.memory",
    "code": "source.code"
})\
.execute()

# COMMAND ----------

# DBTITLE 1,dim_daily
from pyspark.sql.functions import col,row_number,when,lit
from pyspark.sql import Window
from delta.tables import DeltaTable
from src.config import SILVER_DIR, GOLD_DIR

silver_quest_daily_path=f"{SILVER_DIR}quest_daily"
dim_daily_path=f"{GOLD_DIR}dim_daily"

# Read file 
dim_question_df=spark.read.format("delta").load(f"{GOLD_DIR}dim_question")

delta_silver_quest_daily=DeltaTable.forPath(spark,silver_quest_daily_path)
version_quest_daily=delta_silver_quest_daily.history(1).collect()[0][0]

df_silver_quest_daily=spark.read.format("delta")\
    .option("readChangeFeed","true")\
    .option("startingVersion",version_quest_daily)\
    .load(silver_quest_daily_path)
# Update data
update_dim_daily=dim_question_df.alias("q")\
                .join(df_silver_quest_daily.alias("d"),"question_id","right")\
                .withColumn("is_daily",lit(True))\
                .select("d.question_id",
                        "d.question_title",
                        "d.date",
                        "q.difficulty",
                        "is_daily")

# Merge
dim_daily=DeltaTable.forPath(spark,dim_daily_path)

dim_daily.alias("target").merge(
        source=update_dim_daily.alias("source"),
        condition="target.date = source.date"
)\
.whenNotMatchedInsert(values={
        "question_id" : "source.question_id",
        "question_title": "source.question_title",
        "date": "source.date",
        "difficulty": "source.difficulty",
        "is_daily": "source.is_daily"
})\
.execute()



# COMMAND ----------

# DBTITLE 1,dim_contest
from pyspark.sql.functions import col,row_number,when
from delta.tables import DeltaTable
from src.config import SILVER_DIR, GOLD_DIR

silver_contest_infor=f"{SILVER_DIR}contest_infor"
silver_contest_detail=f"{SILVER_DIR}contest_detail"
dim_contest_path=f"{GOLD_DIR}dim_contest"

# Read file
delta_silver_contest_infor=DeltaTable.forPath(spark,silver_contest_infor)
delta_silver_contest_detail=DeltaTable.forPath(spark,silver_contest_detail)

version_contest_infor=delta_silver_contest_infor.history(1).collect()[0][0]
version_contest_detail=delta_silver_contest_detail.history(1).collect()[0][0]

df_silver_contest_infor=spark.read.format("delta")\
    .option("readChangeFeed","true")\
    .option("startingVersion",version_contest_infor)\
    .load(silver_contest_infor)
df_silver_contest_detail=spark.read.format("delta")\
    .option("readChangeFeed","true")\
    .option("startingVersion",version_contest_detail)\
    .load(silver_contest_detail)

dim_question_df=spark.read.format("delta").load(f"{GOLD_DIR}dim_question")

# Update data
df_contest=df_silver_contest_detail.alias("cd").join(df_silver_contest_infor.alias("ci"),"contest_id","inner")\
    .select("cd.contest_id","ci.contest_title","ci.start_time","cd.question_id","cd.credit")

win_credit=Window.partitionBy("c.contest_id")
update_dim_contest=df_contest.alias("c").join(dim_question_df.alias("q"),"question_id","inner")\
        .select("c.contest_id","c.contest_title","c.start_time","c.question_id","q.question_title","q.difficulty","c.credit")

# Merge
dim_contest=DeltaTable.forPath(spark,dim_contest_path)

dim_contest.alias("target").merge(
        source=update_dim_contest.alias("source"),
        condition="target.contest_id = source.contest_id"
)\
.whenNotMatchedInsert(values={
    "contest_id": "source.contest_id",
    "contest_title": "source.contest_title",
    "start_time": "source.start_time",
    "question_id": "source.question_id",
    "question_title": "source.question_title",
    "difficulty": "source.difficulty",
    "credit": "source.credit"
})\
.execute()