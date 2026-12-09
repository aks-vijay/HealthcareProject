# Databricks notebook source
from pyspark.sql.functions import current_timestamp

# COMMAND ----------

catalog = "databricksproject"
schema = "silver"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")
spark.sql(f"USE {catalog}.{schema}")

# COMMAND ----------

bronze_diag_table = f"{catalog}.bronze.bronze_diagnosis_raw"
silver_diag_table = f"{catalog}.{schema}.dim_diagnosis"
silver_checkpoint = "abfss://data@databrickstorageasv.dfs.core.windows.net/silver/dim_diagnosis/checkpoint/"

df_diagnosis_bronze = spark.readStream.table(bronze_diag_table)

df_diagnosis_clean = df_diagnosis_bronze \
                        .dropDuplicates(["diagnosis_code"]) \
                        .withColumn("ingestTime", current_timestamp())

from delta.tables import DeltaTable

def merge_dim_diagnosis(batch_df, batch_id):
    if not spark.catalog.tableExists(silver_diag_table):
        batch_df.write \
            .format("delta") \
            .mode("overwrite") \
            .saveAsTable(silver_diag_table)
    else:
        # load delta table by name and upsert

        dim_diagnosis = DeltaTable.forName(spark, silver_diag_table)

        dim_diagnosis.alias("target") \
            .merge(
                batch_df.alias("source"),
                "target.diagnosis_code = source.diagnosis_code"
            ) \
            .whenNotMatchedInsertAll() \
            .whenMatchedUpdateAll() \
            .execute()
                

df_diagnosis_clean.writeStream \
    .foreachBatch(merge_dim_diagnosis) \
    .outputMode("update") \
    .trigger(availableNow=True) \
    .option("checkpointLocation", silver_checkpoint) \
    .start()