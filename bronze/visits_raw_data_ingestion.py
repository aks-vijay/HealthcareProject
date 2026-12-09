# Databricks notebook source
catalog = "databricksproject"
schema = "bronze"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")
spark.sql(f"USE {catalog}.{schema}")

# COMMAND ----------


source_path = "abfss://data@databrickstorageasv.dfs.core.windows.net/staging/visits/"
checkpoint_path = "abfss://data@databrickstorageasv.dfs.core.windows.net/bronze/visits_raw/checkpoint/"
schema_path = "abfss://data@databrickstorageasv.dfs.core.windows.net/bronze/visits_raw/schema/"

df_raw_visits = (
    spark.readStream \
    .format("cloudFiles")
    .option("cloudFiles.format", "csv")
    .option("header", True)
    .option("inferSchema", True)
    .option("cloudFiles.maxFilesPerTrigger", 1) # read one file at a time
    .option("cloudFiles.SchemaLocation", schema_path)
    .load(source_path)
)

df_raw_visits = df_raw_visits.drop("_rescued_data")

df_raw_visits.writeStream \
    .format("delta") \
    .option("checkpointLocation", checkpoint_path) \
    .outputMode("append") \
    .trigger(availableNow=True) \
    .table(f"{catalog}.{schema}.visits_raw")

# COMMAND ----------

spark.sql(f"SELECT * FROM {catalog}.{schema}.visits_raw").display()

# COMMAND ----------

