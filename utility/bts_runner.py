import sys
from datetime import date
from delta import DeltaTable
from pyspark.sql.functions import col
from pyspark.sql import functions as F
from databricks.sdk import WorkspaceClient
from databricks.labs.dqx.engine import DQEngine


class BtsRunner:
    def __init__(self, spark, logger, args, dataset_name):
        self.spark = spark
        self.logger = logger
        self.args = args
        self.dataset_name = dataset_name

        self.silver_storage_path = self.get_dir(
            args.catalog, args.silver, args.storage, dataset_name
        )
        self.silver_quarantine_path = self.get_dir(
            args.catalog, args.silver, args.quarantine, dataset_name
        )

    def get_dir(self, catalog: str, schema: str, volume: str, dataset_name) -> str:
        return f"/Volumes/{catalog}/{schema}/{volume}/{dataset_name}"

    def extract_data_from_bronze(self, dataset_name: str):
        try:
            bronze_storage_path = self.get_dir(
                self.args.catalog, self.args.bronze, self.args.storage, dataset_name
            )
            bronze_delta = DeltaTable.forPath(self.spark, bronze_storage_path)
            version_latest = bronze_delta.history(1).select("version").collect()[0][0]
            df = (
                self.spark.read.format("delta")
                .option("readChangeFeed", "true")
                .option("startingVersion", version_latest)
                .load(bronze_storage_path)
            )
            return df.where(
                (col("_change_type") != "update_preimage")
                & (col("_change_type") != "delete")
            )
        except Exception as e:
            self.logger.exception(
                f"Exception while extracting {self.dataset_name} from bronze layer: exception_type={type(e).__name__}, error={e}",
            )
            sys.exit()

    def data_quality_check(self, df_clean, checks):
        try:
            dq = DQEngine(WorkspaceClient())
            valid_df, invalid_df = dq.apply_checks_and_split(df_clean, checks)

            valid_df.drop("_errors", "_warnings")
            invalid_df = invalid_df.withColumn(
                "quarantine_date", F.lit(date.today().isoformat()).cast("date")
            )

            return valid_df, invalid_df
        except Exception as e:
            self.logger.exception(
                f"Exception while applying quality check on {self.dataset_name}: exception_type={type(e).__name__}, error={e}",
            )
            sys.exit()
    def load_data_into_silver(self, valid_df, invalid_df, key, mode="merge"):
        try:
            if mode == "merge":
                storage_delta = DeltaTable.forPath(self.spark, self.silver_storage_path)
                storage_delta.alias("target").merge(
                    source=valid_df.alias("source"),
                    condition=f"target.{key} = source.{key}",
                )\
                .whenNotMatchedInsertAll()\
                .whenMatchedUpdateAll().execute()
                
            elif mode == "write":
                valid_df.write.format("delta").mode("overwrite").save(
                    self.silver_storage_path
                )

            invalid_df.write.format("delta").mode("overwrite")\
                .option("replaceWhere", f"quarantine_date = '{date.today().isoformat()}'")\
                .save(self.silver_quarantine_path)
        except Exception as e:
            self.logger.exception(
                f"Exception while loading {self.dataset_name} into silver layer: exception_type={type(e).__name__}, error={e}",
            )
            sys.exit()
