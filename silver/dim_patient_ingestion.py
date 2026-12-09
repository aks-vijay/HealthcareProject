# Databricks notebook source
from pyspark.sql.functions import current_timestamp, sha2, concat_ws, col

# COMMAND ----------

catalog = "databricksproject"
schema = "silver"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")
spark.sql(f"USE {catalog}.{schema}")

# COMMAND ----------

bronze_patient_table = f"{catalog}.bronze.patients_raw"
silver_patient_table = f"{catalog}.{schema}.dim_patient"
silver_checkpoint = "abfss://data@databrickstorageasv.dfs.core.windows.net/silver/dim_patient/checkpoint/"

df_bronze_patient= spark.readStream.table(bronze_patient_table)

df_silver_patient = df_bronze_patient \
                        .dropDuplicates(["patient_id"]) \
                        .withColumn("patient_first_name_masked", sha2(concat_ws("|", col("first_name"), col("last_name")), 256)) \
                        .withColumn("ingesttime", current_timestamp())

# COMMAND ----------

from delta.tables import DeltaTable

def merge_dim_patient(batch_df, batch_id):
    if not spark.catalog.tableExists(silver_patient_table):
        batch_df.write.format("delta") \
            .mode("overwrite") \
            .saveAsTable(silver_patient_table)
    else:
        dim_hospital = DeltaTable.forName(spark, silver_patient_table) # load the table to object

        (
            dim_hospital.alias("target")
                .merge(
                        batch_df.alias("source"),
                        "target.patient_id = source.patient_id",
                      )
                    .whenMatchedUpdateAll()
                    .whenNotMatchedInsertAll()
                    .execute()
        )

# COMMAND ----------

df_silver_patient.writeStream \
    .foreachBatch(merge_dim_patient) \
    .outputMode("update") \
    .trigger(availableNow=True) \
    .option("checkpointLocation", silver_checkpoint) \
    .start()


# COMMAND ----------

