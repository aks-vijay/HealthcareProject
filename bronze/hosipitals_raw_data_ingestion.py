# Databricks notebook source
catalog = "databricksproject"
schema = "bronze"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")
spark.sql(f"USE {catalog}.{schema}")

# COMMAND ----------


source_path = f"abfss://data@databrickstorageasv.dfs.core.windows.net/staging/hosipitals"
checkpoint_path = f"abfss://data@databrickstorageasv.dfs.core.windows.net/bronze/hosipitals_raw/checkpoint/"
schema_path = f"abfss://data@databrickstorageasv.dfs.core.windows.net/bronze/hosipitals_raw/schema/"

df_raw_hospitals = (
    spark.readStream.format("cloudfiles")
    .option("cloudFiles.format", "csv")
    .option("header", True)
    .option("inferSchema", True)
    .option("cloudFiles.schemaLocation", schema_path)
    .option("maxFilesPerTrigger", 1)
    .load(source_path)
)

df_raw_hospitals = df_raw_hospitals.drop("_rescued_data")

df_raw_hospitals.writeStream \
    .format("delta") \
    .option("checkpointLocation", checkpoint_path) \
    .outputMode("append") \
    .trigger(availableNow=True) \
    .table(f"{catalog}.{schema}.hospitals_raw")