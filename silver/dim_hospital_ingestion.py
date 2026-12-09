# Databricks notebook source
from pyspark.sql.functions import current_timestamp

# COMMAND ----------

catalog = "databricksproject"
schema = "silver"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")
spark.sql(f"USE {catalog}.{schema}")

# COMMAND ----------

bronze_hosp_table = f"{catalog}.bronze.hospitals_raw"
silver_hosp_table = f"{catalog}.{schema}.dim_hospital"
silver_checkpoint = "abfss://data@databrickstorageasv.dfs.core.windows.net/silver/dim_hospital/checkpoint/"

df_bronze_hospital = spark.readStream.table(bronze_hosp_table)

df_silver_hospital = df_bronze_hospital \
                        .dropDuplicates(["hospital_id"]) \
                        .withColumn("ingesttime", current_timestamp())

# COMMAND ----------

from delta.tables import DeltaTable

def merge_dim_hospital(batch_df, batch_id):
    if not spark.catalog.tableExists(silver_hosp_table):
        batch_df.write.format("delta") \
            .mode("overwrite") \
            .saveAsTable(silver_hosp_table)
    else:
        dim_hospital = DeltaTable.forName(spark, silver_hosp_table) # load the table to object

        (
            dim_hospital.alias("target")
                .merge(
                        batch_df.alias("source"),
                        "target.hospital_id = source.hospital_id",
                      )
                    .whenMatchedUpdateAll()
                    .whenNotMatchedInsertAll()
                    .execute()
        )

# COMMAND ----------

df_silver_hospital.writeStream \
    .foreachBatch(merge_dim_hospital) \
    .outputMode("update") \
    .trigger(availableNow=True) \
    .option("checkpointLocation", silver_checkpoint) \
    .start()
