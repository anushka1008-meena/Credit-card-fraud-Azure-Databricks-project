# Databricks notebook source
from pyspark.sql.functions import col, when, count, length
from pyspark.sql import Row

# COMMAND ----------

spark.conf.set(
    "fs.azure.account.key.datastoragefraud.dfs.core.windows.net",
    "secret_key"
)

# COMMAND ----------

bronze_path = "abfss://bronze@datastoragefraud.dfs.core.windows.net/parquet/historical"
silver_dest_path = "abfss://silver@datastoragefraud.dfs.core.windows.net/data_quality_report"

customers_path = "abfss://silver@datastoragefraud.dfs.core.windows.net/customers"
merchants_path = "abfss://silver@datastoragefraud.dfs.core.windows.net/merchants"
transactions_path = "abfss://silver@datastoragefraud.dfs.core.windows.net/transactions"
locations_path = "abfss://silver@datastoragefraud.dfs.core.windows.net/locations"
fraud_path = "abfss://silver@datastoragefraud.dfs.core.windows.net/fraud"

# COMMAND ----------

df = spark.read \
.format("delta") \
.load(bronze_path)

# COMMAND ----------

# df.show(1, truncate=False)
# df.printSchema()


# COMMAND ----------

# Data validation rules


validation_results = [
    Row(
        Validation_rule = "Null transaction ID",
        Failed_records = df.filter(col("trans_num").isNull()).count()
    ),

    Row(
        Validation_rule = "Null Merchant",
        Failed_records = df.filter(col("merchant").isNull()).count()
    ),

    Row(
        Validation_rule = "Null Customer first name",
        Failed_records = df.filter(col("first").isNull()).count()
    ),

    Row(
        Validation_rule = "Null Customer last name",
        Failed_records = df.filter(col("last").isNull()).count()
    ),

    Row(
        Validation_rule = "Invalid Amount",
        Failed_records = df.filter(col("amt") <= 0).count()
    ),

    Row(
        Validation_rule = "Invalid Fraud flag",
        Failed_records = df.filter(~col("is_fraud").isin(0, 1)).count()
    ),

    Row(
        Validation_rule = "Duplicate Transactions",
        Failed_records = df.count() - df.dropDuplicates(["trans_num"]).count()
    ),
    
    Row(
        Validation_rule = "Null Credit Card Number",
        Failed_records = df.filter(col("cc_num").isNull()).count()
    ),


    Row(
        Validation_rule = " Invalid Transaction date",
        Failed_records = df.filter(col("trans_date_trans_time").isNull()).count()
    ),

    Row(
        Validation_rule = "Invalid Latitude / Longitude",
        Failed_records = df.filter(
            (col("lat") < -90) | (col("lat") > 90) | (col("long") < -180) | (col("long") > 180)).count()
    )
]

# COMMAND ----------


dq_report = spark.createDataFrame(validation_results)
dq_report.show(truncate=False)

# COMMAND ----------

dq_report.write \
.format("delta") \
.mode("overwrite") \
.save(silver_dest_path)


# COMMAND ----------

clean_df = df.dropDuplicates() \
        .filter(col("trans_num").isNotNull()) \
        .filter(col("merchant").isNotNull()) \
        .filter(col("first").isNotNull()) \
        .filter(col("last").isNotNull()) \
        .filter(col("cc_num").isNotNull()) \
        .filter(col("trans_date_trans_time").isNotNull()) \
        .filter(col("amt") > 0) \
        .filter(col("is_fraud").isin(0, 1))


# COMMAND ----------

# Customers table
customers = clean_df.select(
    "cc_num",
    "first",
    "last",
    "gender",
    "dob",
    "job"
).dropDuplicates(["cc_num"])


# Merchant table
merchants = clean_df.select(
    "merchant",
    "category"
).dropDuplicates(["merchant"])


# Transactions table
transactions = clean_df.select(
    "trans_num",
    "trans_date_trans_time",
    "cc_num",
    "merchant",
    "amt",
    "unix_time"
)


# Locatino table
locations = clean_df.select(
    "cc_num",
    "street",
    "city",
    "state",
    "zip",
    "lat",
    "long"
).dropDuplicates(["cc_num"])


# Fraud table
fraud = clean_df.select(
    "trans_num",
    "is_fraud"
)
fraud.show(5, truncate=False)

# COMMAND ----------

customers.write \
.format("delta") \
.mode("overwrite") \
.save(customers_path)

merchants.write \
.format("delta") \
.mode("overwrite") \
.save(merchants_path)

transactions.write \
.format("delta") \
.mode("overwrite") \
.option("overwriteSchema", "true") \
.save(transactions_path)

locations.write \
.format("delta") \
.mode("overwrite") \
.option("overwriteSchema", "true") \
.save(locations_path)

fraud.write \
.format("delta") \
.mode("overwrite") \
.save(fraud_path)

print("Customers :", customers.count())
print("Merchants :", merchants.count())
print("Transactions :", transactions.count())
print("Locations :", locations.count())
print("Fraud :", fraud.count())

# COMMAND ----------

