# Databricks notebook source
from pyspark.sql.functions import *
from pyspark.sql.window import Window


# COMMAND ----------

df = spark.read.table("databricksproject.silver.fact_visit")

# COMMAND ----------

w = Window.partitionBy("patient_id").orderBy("admission_date")

df_with_prev = df \
                .withColumn("prev_discharge", lag("discharge_date", 1).over(w)) \
                .withColumn("days_last_visit", date_diff(col("admission_date"), col("prev_discharge"))) \
                .withColumn("is_readmission_30d", when(col("days_last_visit") <= 30, 1).otherwise(0))

# COMMAND ----------

df_gold = df_with_prev \
            .groupBy(
                "hospital_id",
                "hospital_name",
                "diagnosis_desc"
            ) \
            .agg(
                count("*").alias("total_visits"),
                sum("is_readmission_30d").alias("total_readmissions"),
                round(sum("is_readmission_30d") / count("*"), 2).alias("readmission_rate"),
                sum("cost").alias("total_cost"),
                avg("cost").alias("avg_cost")
            ) \
            .withColumn("gold_load_timestamp", current_timestamp())

# COMMAND ----------

df_gold.display()

# COMMAND ----------

