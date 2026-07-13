# Databricks notebook source
from pyspark.sql.functions import col, count, sum, round
from pyspark.sql import Row

# COMMAND ----------

spark.conf.set(
    "fs.azure.account.key.datastoragefraud.dfs.core.windows.net",
    "secret_key"
)

# COMMAND ----------

transactions_path = "abfss://silver@datastoragefraud.dfs.core.windows.net/transactions"

customers_path = "abfss://silver@datastoragefraud.dfs.core.windows.net/customers"

merchants_path = "abfss://silver@datastoragefraud.dfs.core.windows.net/merchants"

locations_path = "abfss://silver@datastoragefraud.dfs.core.windows.net/locations"

fraud_path = "abfss://silver@datastoragefraud.dfs.core.windows.net/fraud"

# COMMAND ----------

incremental_path = "abfss://bronze@datastoragefraud.dfs.core.windows.net/parquet/incremental"

# COMMAND ----------

new_df = spark.read \
    .format("delta") \
    .load(incremental_path)

# new_df.show(5, truncate=False)

# COMMAND ----------

validation_results = [
    Row(
        Validation_rule = "Null Transaction ID",
        Failed_records = new_df.filter(col("trans_num").isNull()).count()
    ),

    Row(
        Validation_rule = "Null Merchant",
        Failed_records = new_df.filter(col("merchant").isNull()).count()
    ),

    Row(
        Validation_rule = "Invalid Amount",
        Failed_records = new_df.filter(col("amt") <= 0).count()
    ),

    Row(
        Validation_rule = "Invalid Fraud Flag",
        Failed_records = new_df.filter(~col("is_fraud").isin(0,1)).count()
    ),

    Row(
        Validation_rule = "Duplicate Transactions",
        Failed_records = new_df.count() - new_df.dropDuplicates(["trans_num"]).count()
    )
]

# COMMAND ----------

dq_report = spark.createDataFrame(validation_results)
# dq_report.show(truncate=False)

# COMMAND ----------

clean_incremental_df = new_df \
    .dropDuplicates(["trans_num"]) \
    .filter(col("trans_num").isNotNull()) \
    .filter(col("merchant").isNotNull()) \
    .filter(col("amt") > 0) \
    .filter(col("is_fraud").isin(0,1))

# COMMAND ----------

# Customer incremental table
customers_incremental = clean_incremental_df.select(
    "cc_num",
    "first",
    "last",
    "gender",
    "dob",
    "job"
).dropDuplicates(["cc_num"])


# Merchant incremental table
merchants_incremental = clean_incremental_df.select(
    "merchant",
    "category"
).dropDuplicates(["merchant"])


# Transaction incremental table
transactions_incremental = clean_incremental_df.select(
    "trans_num",
    "trans_date_trans_time",
    "cc_num",
    "merchant",
    "amt",
    "unix_time"
)


# Location incremental table
locations_incremental = clean_incremental_df.select(
    "cc_num",
    "street",
    "city",
    "state",
    "zip",
    "lat",
    "long"
).dropDuplicates(["cc_num"])


# Fraud incremental table
fraud_incremental = clean_incremental_df.select(
    "trans_num",
    "is_fraud"
)

# COMMAND ----------

customers_incremental.write \
    .format("delta") \
    .mode("append") \
    .save(customers_path)


merchants_incremental.write \
    .format("delta") \
    .mode("append") \
    .save(merchants_path)


transactions_incremental.write \
    .format("delta") \
    .mode("append") \
    .save(transactions_path)


locations_incremental.write \
    .format("delta") \
    .mode("append") \
    .save(locations_path)


fraud_incremental.write \
    .format("delta") \
    .mode("append") \
    .save(fraud_path)

# COMMAND ----------

transactions_df = spark.read \
    .format("delta") \
    .load(transactions_path)

print("Total Transactions :", transactions_df.count())