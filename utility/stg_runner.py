import sys
from delta import DeltaTable
from pyspark.sql import functions as F


class StgRunner:
    def __init__(self, spark, logger, args, dataset_name):
        self.spark = spark
        self.logger = logger
        self.args = args
        self.dataset_name = dataset_name

        self.gold_storage_path = self.get_dir(
            args.catalog, args.gold, args.storage, dataset_name
        )

    def get_dir(self, catalog: str, schema: str, volume: str, dataset_name) -> str:
        return f"/Volumes/{catalog}/{schema}/{volume}/{dataset_name}"

    def extract_data_from_silver(self, dataset_name: str):
        try:
            silver_storage_path = self.get_dir(
                self.args.catalog, self.args.silver, self.args.storage, dataset_name
            )

            delta = DeltaTable.forPath(self.spark, silver_storage_path)
            version_latest = delta.history(1).collect()[0][0]
            df = (
                self.spark.read.format("delta")
                .option("readChangeFeed", "true")
                .option("startingVersion", version_latest)
                .load(silver_storage_path)
            )
            return df.where(
                (F.col("_change_type") != "update_preimage")
                & (F.col("_change_type") != "delete")
            )
        except Exception as e:
            self.logger.exception(
                f"Exception while extracting {self.dataset_name} from silver layer: exception_type={type(e).__name__}, error={e}",
            )
            sys.exit()

    def load_data_into_gold(self, df_aggregate, key, mode):
        if df_aggregate.isEmpty():
            return False
        try:
            if mode == "merge":
                delta_gold = DeltaTable.forPath(self.spark, self.gold_storage_path)

                delta_gold.alias("target").merge(
                    source=df_aggregate.alias("source"),
                    condition=f"target.{key} = source.{key}",
                ).whenNotMatchedInsertAll().whenMatchedUpdateAll().execute()
            elif mode == "write":
                df_aggregate.write.format("delta").mode("overwrite").save(
                    self.gold_storage_path
                )
            else:
                return False
            return True
        except Exception as e:
            self.logger.exception(
                f"Exception while loading data into gold: exception_type={type(e).__name__}, error={e}",
            )
            sys.exit()

    def get_num_ouput_rows(self, status):
        try:
            if not status:
                return 0
            delta = DeltaTable.forPath(self.spark, self.gold_storage_path)
            operationMetrics = (
                delta.history(1).select("operationMetrics").collect()[0][0]
            )
            numOutputRows = operationMetrics.get("numOutputRows")
            return numOutputRows
        except Exception as e:
            self.logger.exception(
                f"Exception while getting numOuputRows: exception_type={type(e).__name__}, error={e}",
            )
            sys.exit()
