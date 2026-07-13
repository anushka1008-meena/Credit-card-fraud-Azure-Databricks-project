# Databricks notebook source
from pyspark.sql.functions import col, count, sum, round, month, year, avg, lit

# COMMAND ----------

spark.conf.set(
    "fs.azure.account.key.datastoragefraud.dfs.core.windows.net",
    "secret_key"
)

# COMMAND ----------

transactions_path = "abfss://silver@datastoragefraud.dfs.core.windows.net/transactions"

fraud_path = "abfss://silver@datastoragefraud.dfs.core.windows.net/fraud"

merchants_path = "abfss://silver@datastoragefraud.dfs.core.windows.net/merchants"

customers_path = "abfss://silver@datastoragefraud.dfs.core.windows.net/customers"

locations_path = "abfss://silver@datastoragefraud.dfs.core.windows.net/locations"

fraud_by_merchant_path = "abfss://gold@datastoragefraud.dfs.core.windows.net/fraud_by_merchant"

fraud_by_category_path = "abfss://gold@datastoragefraud.dfs.core.windows.net/fraud_by_category"

fraud_by_state_path = "abfss://gold@datastoragefraud.dfs.core.windows.net/fraud_by_state"

# COMMAND ----------

transaction_summary_path = "abfss://gold@datastoragefraud.dfs.core.windows.net/transaction_summary"

fraud_summary_path = "abfss://gold@datastoragefraud.dfs.core.windows.net/fraud_summary"

merchant_summary_path = "abfss://gold@datastoragefraud.dfs.core.windows.net/merchant_summary"

category_summary_path = "abfss://gold@datastoragefraud.dfs.core.windows.net/category_summary"

state_summary_path = "abfss://gold@datastoragefraud.dfs.core.windows.net/state_summary"

monthly_summary_path = "abfss://gold@datastoragefraud.dfs.core.windows.net/monthly_summary"

# COMMAND ----------

transactions = spark.read \
.format("delta") \
.load(transactions_path)

fraud = spark.read \
.format("delta") \
.load(fraud_path)

merchants = spark.read \
.format("delta") \
.load(merchants_path)

customers = spark.read \
.format("delta") \
.load(customers_path)

locations = spark.read \
.format("delta") \
.load(locations_path)

# COMMAND ----------

transactions = transactions.dropDuplicates(["trans_num"])

fraud = fraud.dropDuplicates(["trans_num"])

customers = customers.dropDuplicates(["cc_num"])

locations = locations.dropDuplicates(["cc_num"])

merchants = merchants.dropDuplicates(["merchant"])

# COMMAND ----------

gold_df = transactions \
.join(fraud, "trans_num", "inner") \
.join(merchants, "merchant", "left") \
.join(customers, "cc_num", "left") \
.join(locations, "cc_num", "left")

# gold_df.show(truncate=False)

# COMMAND ----------

transaction_summary = gold_df.agg(
    count("trans_num").alias("Total_Transactions"),
    round(sum("amt"), 2).alias("Total_Transaction_Amount"),
    round(avg("amt"), 2).alias("Average_Transaction_Amount")
)

# transaction_summary.show(truncate=False)

# COMMAND ----------

transaction_summary.write \
.format("delta") \
.mode("overwrite") \
.save(transaction_summary_path)

# COMMAND ----------

total_transactions = gold_df.count()

fraud_summary = gold_df.filter(col("is_fraud") == 1).agg(
    count("trans_num").alias("Total_Fraud_Transactions"),
    round(sum("amt"), 2).alias("Total_Fraud_Amount")
)

fraud_summary = fraud_summary.withColumn(
    "Fraud_Percentage",
    round((col("Total_Fraud_Transactions") / lit(total_transactions)) * 100, 2)
)
# fraud_summary.show(truncate=False)

# COMMAND ----------

fraud_summary.write \
.format("delta") \
.mode("overwrite") \
.save(fraud_summary_path)

# COMMAND ----------

merchant_summary = gold_df.groupBy("merchant").agg(
    count("trans_num").alias("Total_Transactions"),
    round(sum("amt"), 2).alias("Total_Amount")
)

# merchant_summary.show(10, truncate=False)

# COMMAND ----------

merchant_summary.write \
.format("delta") \
.mode("overwrite") \
.save(merchant_summary_path)

# COMMAND ----------

category_summary = gold_df.groupBy("category").agg(
    count("trans_num").alias("Total_Transactions"),
    round(sum("amt"), 2).alias("Total_Amount")
)

# category_summary.show(5, truncate=False)

# COMMAND ----------

category_summary.write \
.format("delta") \
.mode("overwrite") \
.save(category_summary_path)

# COMMAND ----------

state_summary = gold_df.groupBy("state").agg(
    count("trans_num").alias("Total_Transactions"),
    round(sum("amt"), 2).alias("Total_Amount")
)

# state_summary.show(5, truncate=False)

# COMMAND ----------

state_summary.write \
.format("delta") \
.mode("overwrite") \
.save(state_summary_path)

# COMMAND ----------

monthly_summary = gold_df \
.withColumn("Year", year(col("trans_date_trans_time"))) \
.withColumn("Month", month(col("trans_date_trans_time"))) \
.groupBy("Year", "Month") \
.agg(
    count("trans_num").alias("Total_Transactions"),
    round(sum("amt"), 2).alias("Total_Amount")
).orderBy("Year", "Month")

# monthly_summary.show(5, truncate=False)

# COMMAND ----------

monthly_summary.write \
.format("delta") \
.mode("overwrite") \
.save(monthly_summary_path)

# COMMAND ----------


fraud_by_merchant = gold_df.filter(col("is_fraud") == 1) \
.groupBy("merchant") \
.agg(
    count("trans_num").alias("Fraud_Transactions"),
    round(sum("amt"), 2).alias("Fraud_Amount")
)

# fraud_by_merchant.show(truncate=False)

# COMMAND ----------

fraud_by_merchant.write \
.format("delta") \
.mode("overwrite") \
.save(fraud_by_merchant_path)

# COMMAND ----------

fraud_by_category = gold_df.filter(col("is_fraud") == 1) \
.groupBy("category") \
.agg(
    count("trans_num").alias("Fraud_Transactions"),
    round(sum("amt"), 2).alias("Fraud_Amount")
)

# fraud_by_category.show(truncate=False)

# COMMAND ----------

fraud_by_category.write \
.format("delta") \
.mode("overwrite") \
.save(fraud_by_category_path)

# COMMAND ----------

fraud_by_state = gold_df.filter(col("is_fraud") == 1) \
.groupBy("state") \
.agg(
    count("trans_num").alias("Fraud_Transactions"),
    round(sum("amt"), 2).alias("Fraud_Amount")
)

# fraud_by_state.show(truncate=False)

# COMMAND ----------

fraud_by_state.write \
.format("delta") \
.mode("overwrite") \
.save(fraud_by_state_path)

# COMMAND ----------

df = spark.read.format("delta").load(transactions_path)
df.write.format("delta").mode("overwrite").saveAsTable("default.transactions_path")

df = spark.read.format("delta").load(fraud_path)
df.write.format("delta").mode("overwrite").saveAsTable("default.fraud_path")

df = spark.read.format("delta").load(merchants_path)
df.write.format("delta").mode("overwrite").saveAsTable("default.merchants_path")

df = spark.read.format("delta").load(customers_path)
df.write.format("delta").mode("overwrite").saveAsTable("default.customers_path")

df = spark.read.format("delta").load(locations_path)
df.write.format("delta").mode("overwrite").saveAsTable("default.locations_path")

df = spark.read.format("delta").load(fraud_by_merchant_path)
df.write.format("delta").mode("overwrite").saveAsTable("default.fraud_by_merchant_path")

df = spark.read.format("delta").load(fraud_by_category_path)
df.write.format("delta").mode("overwrite").saveAsTable("default.fraud_by_category_path")

df = spark.read.format("delta").load(fraud_by_state_path)
df.write.format("delta").mode("overwrite").saveAsTable("default.fraud_by_state")

# COMMAND ----------

transaction_summary.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("default.transaction_summary")

fraud_summary.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("default.fraud_summary")

merchant_summary.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("default.merchant_summary")

category_summary.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("default.category_summary")

state_summary.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("default.state_summary")

monthly_summary.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("default.monthly_summary")

fraud_by_state.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("default.fraud_by_state")

fraud_by_category.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("default.fraud_by_category")

fraud_by_merchant.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("default.fraud_by_merchant")

# COMMAND ----------

print("Transactions :", transactions.count())
print("Fraud :", fraud.count())
print("Customers :", customers.count())
print("Merchants :", merchants.count())
print("Locations :", locations.count())
print("Gold :", gold_df.count())

# COMMAND ----------

transaction_summary.show(truncate=False)
fraud_summary.show(truncate=False)

# COMMAND ----------

