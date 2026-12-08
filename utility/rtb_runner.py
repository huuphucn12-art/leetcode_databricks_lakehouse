import sys
from delta.tables import DeltaTable
from utility.times import *
class RtbRunner:
    def __init__(self, spark, dbuitls, logger, args, dataset_name, frequency, session):
        self.spark = spark
        self.logger = logger
        self.args = args
        self.dataset_name = dataset_name
        
        self.session = session 
        self.dbutils = dbuitls
        self.frequency = frequency

        self.bronze_storage_path = self.get_dir(
            args.catalog, args.bronze, args.storage, dataset_name
        )

    def get_dir(self, catalog: str, schema: str, volume: str, dataset_name) -> str:
        return f"/Volumes/{catalog}/{schema}/{volume}/{dataset_name}"

    def is_empty_data(self):
        try: 
            folder = self.dbutils.fs.ls(self.bronze_storage_path)
            if len(folder) > 1:
                return False
            else:
                return True
        except Exception as e:
            self.logger.exception(f"Exception while checking data exist: exception_type={type(e).__name__}, error={e}",)
            sys.exit()     

    def get_num_ouput_rows(self, status):
        if not status:
            return 0 
        try:
            delta = DeltaTable.forPath(self.spark, self.bronze_storage_path)
            operationMetrics = delta.history(1).select("operationMetrics").collect()[0][0]
            numOutputRows = operationMetrics.get("numOutputRows")
            return numOutputRows
        except Exception as e:
            self.logger.exception(f"Exception while getting numOuputRows: exception_type={type(e).__name__}, error={e}",)
            sys.exit()    
    def get_fetching_type(self) -> str:
        if self.frequency == "weekly":       
            if self.is_empty_data():
                return "full"
            else:
                if is_valid_weekend():
                    return "update"
        elif self.frequency == "daily":
            if self.is_empty_data():
                return "full"
            else:
                return "update"
        return "none"
    def load_data_into_bronze(self, data, key, mode):
        if not data:
            return False
        try:
            if mode == "merge":
                df = self.spark.createDataFrame(data=data)
                delta = DeltaTable.forPath(self.spark, self.bronze_storage_path)

                delta.alias("target").merge(
                    source=df.alias("source"), 
                    condition=f"target.{key} = source.{key}"
                )\
                .whenNotMatchedInsertAll()\
                .whenMatchedUpdateAll().execute()
            elif mode == "write":
                df = self.spark.createDataFrame(data=data)
                df.write.format("delta").mode("overwrite").save(self.bronze_storage_path)
            else:
                return False
            return True
        except Exception as e:
            self.logger.exception(f"Exception while loading data: exception_type={type(e).__name__}, error={e}",)
            sys.exit()
        

