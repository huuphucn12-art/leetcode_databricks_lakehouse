from delta.tables import DeltaTable

def is_empty_data(dbutils, path):
    folder = dbutils.fs.ls(path)
    if len(folder) > 1:
        return False
    else:
        return True
    
def merge_data_into_bronze(spark,logger, data, path, key):
    if not data:
        return
    try:
        df = spark.createDataFrame(data=data)
        delta = DeltaTable.forPath(spark, path)

        delta.alias("target").merge(
            source=df.alias("source"), 
            condition=f"target.{key} = source.{key}"
        )\
        .whenNotMatchedInsertAll()\
        .whenMatchedUpdateAll().execute()

    except Exception as e:
        logger.exception(f"Exception while merging data: exception_type={type(e).__name__}, error={e}",)

def writing_data_into_bronze(spark, logger, data, path):
    if not data:
        return 
    try:
        df_quest_topic = spark.createDataFrame(data=data)
        df_quest_topic.write.format("delta").mode("overwrite").save(path)

    except Exception as e:
        logger.exception(f"Exception while writing data: exception_type={type(e).__name__}, error={e}",)

    
def get_num_ouput_rows(spark, path):
    delta = DeltaTable.forPath(spark, path)
    operationMetrics = delta.history(1).select("operationMetrics").collect()[0][0]
    numOutputRows = operationMetrics.get("numOutputRows")
    return numOutputRows

