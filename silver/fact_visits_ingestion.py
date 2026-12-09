# Databricks notebook source
from pyspark.sql.functions import current_timestamp, col, lag, to_date, date_diff
from delta.tables import DeltaTable

# COMMAND ----------

catalog = "databricksproject"
schema = "silver"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")
spark.sql(f"USE {catalog}.{schema}")

# COMMAND ----------

bronze_visit_table = f"{catalog}.bronze.visits_raw"
silver_visit_table = f"{catalog}.{schema}.fact_visit"
silver_checkpoint = "abfss://data@databrickstorageasv.dfs.core.windows.net/silver/fact_visit/checkpoint/"

silver_diagnosis_table = "databricksproject.silver.dim_diagnosis"
silver_hospital_table = "databricksproject.silver.dim_hospital"
silver_patient_table = "databricksproject.silver.dim_patient"
bronze_visit_table = "databricksproject.bronze.visits_raw"


# COMMAND ----------

# read all tables
df_silver_diagnosis = spark.read.table(silver_diagnosis_table)
df_silver_hospital = spark.read.table(silver_hospital_table)
df_silver_patient = spark.read.table(silver_patient_table)
df_bronze_visit= spark.readStream.table(bronze_visit_table)

# data cleaning
df_silver_patient = df_silver_patient.withColumnRenamed("city", "patient_city")
df_silver_hospital = df_silver_hospital.withColumnRenamed("city", "hospital_city")

# join clean fact visit with dimension table
df_fact_combined = df_bronze_visit \
                    .join(df_silver_patient, on="patient_id", how="left") \
                    .join(df_silver_hospital, on="hospital_id", how="left") \
                    .join(df_silver_diagnosis, on="diagnosis_code") \
                    .withColumn("admission_date", to_date("admission_date")) \
                    .withColumn("discharge_date", to_date("discharge_date")) \
                    .withColumn("load_timestamp", current_timestamp()) \
                    .select("diagnosis_code", "hospital_id", "patient_id", "visit_id", "admission_date", "discharge_date", "cost", "first_name", "last_name", "gender", "dob", "patient_city", "patient_first_name_masked", "hospital_name", "hospital_city", "bed_count", "diagnosis_desc", "load_timestamp")

# COMMAND ----------

from delta.tables import DeltaTable

def merge_fact_visit(batch_df, batch_id):
    if not spark.catalog.tableExists(silver_visit_table):
        batch_df.write.format("delta") \
            .mode("overwrite") \
            .saveAsTable(silver_visit_table)
    else:
        dim_hospital = DeltaTable.forName(spark, silver_visit_table) # load the table to object

        (
            dim_hospital.alias("target")
                .merge(
                        batch_df.alias("source"),
                        "target.visit_id = source.visit_id",
                      )
                    .whenMatchedUpdateAll()
                    .whenNotMatchedInsertAll()
                    .execute()
        )

# COMMAND ----------

df_fact_combined.writeStream \
    .foreachBatch(merge_fact_visit) \
    .outputMode("update") \
    .trigger(availableNow=True) \
    .option("checkpointLocation", silver_checkpoint) \
    .start()


# COMMAND ----------

