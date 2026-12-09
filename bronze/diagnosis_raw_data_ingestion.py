# Databricks notebook source
# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS databricksproject.bronze;

# COMMAND ----------



catalog = "databricksproject"
schema = "bronze"

source_path = "abfss://data@databrickstorageasv.dfs.core.windows.net/staging/diagnosis/"
checkpoint_path = "abfss://data@databrickstorageasv.dfs.core.windows.net/bronze/diagnosis_raw/checkpoint/"
schema_path = "abfss://data@databrickstorageasv.dfs.core.windows.net/bronze/diagnosis_raw/schema/"

df = spark.readStream.format("cloudFiles") \
        .option("cloudFiles.format", "csv") \
        .option("header", True) \
        .option("inferSchema", True) \
        .option("cloudFiles.maxFilesPerTrigger", 1) \
        .option("cloudFiles.schemaLocation", schema_path) \
        .load(source_path)

df = df.drop("_rescued_data")

df.writeStream \
    .format("delta") \
    .option("checkpointLocation", checkpoint_path) \
    .outputMode("append") \
    .trigger(availableNow=True) \
    .table(f"{catalog}.{schema}.bronze_diagnosis_raw")



# COMMAND ----------

spark.sql(f"SELECT * FROM {catalog}.{schema}.bronze_diagnosis_raw").display()

# COMMAND ----------

