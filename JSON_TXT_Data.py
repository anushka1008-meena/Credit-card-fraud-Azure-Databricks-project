# Databricks notebook source
spark.conf.set(
    "fs.azure.account.key.datastoragefraud.dfs.core.windows.net",
    "secret_key"
)

# COMMAND ----------

json_path = "abfss://bronze@datastoragefraud.dfs.core.windows.net/json/fraud_alerts.json"

alerts_df = spark.read \
.option("multiline", "true") \
.format("json") \
.load(json_path)

alerts_df.show(truncate=False)

# COMMAND ----------

txt_path = "abfss://bronze@datastoragefraud.dfs.core.windows.net/txt/system_logs.txt"

logs_df = spark.read \
.text(txt_path)

logs_df.show(truncate=False)

# COMMAND ----------

print("Total JSON Alerts :", alerts_df.count())

print("Total TXT Logs :", logs_df.count())

# COMMAND ----------

