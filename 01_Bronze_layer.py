# Databricks notebook source
from pyspark.sql import SparkSession

# COMMAND ----------

spark.conf.set(
    "fs.azure.account.key.datastoragefraud.dfs.core.windows.net",
    "secret_key"
)

# COMMAND ----------

historical_csv = "abfss://bronze@datastoragefraud.dfs.core.windows.net/csv/historical/historical_transactions.csv"
incremental_csv = "abfss://bronze@datastoragefraud.dfs.core.windows.net/csv/incremental/new_transactions.csv"

historical_delta = "abfss://bronze@datastoragefraud.dfs.core.windows.net/parquet/historical"
incremental_delta = "abfss://bronze@datastoragefraud.dfs.core.windows.net/parquet/incremental"

# COMMAND ----------

historical_df = spark.read \
.format("csv") \
.option("header","true") \
.option("inferSchema","true") \
.load(historical_csv)
display(historical_df.limit(5))


incremental_df = spark.read \
.format("csv") \
.option("header","true") \
.option("inferSchema","true") \
.load(incremental_csv)
display(incremental_df.limit(5))

print("Historical Records :", historical_df.count())
print("Incremental Records :", incremental_df.count())

# COMMAND ----------

historical_df.write \
.format("delta") \
.mode("overwrite") \
.save(historical_delta)


incremental_df.write \
.format("delta") \
.mode("overwrite") \
.save(incremental_delta)

# COMMAND ----------

