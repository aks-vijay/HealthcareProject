# Databricks notebook source
catalog = "databricksproject"
schema = "bronze"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")
spark.sql(f"USE {catalog}.{schema}")

# COMMAND ----------

source_path = "abfss://data@databrickstorageasv.dfs.core.windows.net/staging/patients/"
checkpoint_path = "abfss://data@databrickstorageasv.dfs.core.windows.net/bronze/patients_raw/checkpoint/"
schema_path = "abfss://data@databrickstorageasv.dfs.core.windows.net/bronze/patients_raw/schema/"

df_patients_raw = (
                    spark.readStream
                    .format("cloudFiles")
                    .option("cloudFiles.format", "csv")
                    .option("header", True)
                    .option("inferSchema", True)
                    .option("cloudFiles.maxFilesPerTrigger", 1)
                    .option("cloudFiles.schemaLocation", schema_path)
                    .load(source_path)
                )

df_patients_raw = df_patients_raw.drop("_rescued_data")

df_patients_raw.writeStream \
    .format("delta") \
    .option("checkPointLocation", checkpoint_path) \
    .outputMode("append") \
    .trigger(availableNow=True) \
    .table(f"{catalog}.{schema}.patients_raw")

# COMMAND ----------

