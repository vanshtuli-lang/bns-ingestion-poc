# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Silver ➜ Gold
# MAGIC Run by Airflow (`databricks_tour` > `silver_to_gold`). Builds a per-province spending summary.

# COMMAND ----------

from pyspark.sql import functions as F

transactions = spark.table("bns_poc.silver.transactions")
accounts = spark.table("bns_poc.silver.accounts")
customers = spark.table("bns_poc.silver.customers")

is_debit = F.col("txn_type") == "DEBIT"

province_summary = (
    transactions.join(accounts, "account_id")
    .join(customers, "customer_id")
    .groupBy("province")
    .agg(
        F.countDistinct("customer_id").alias("customers"),
        F.count("*").alias("transactions"),
        F.sum(F.when(is_debit, F.col("amount")).otherwise(0)).alias("total_spent"),
        F.sum(F.when(~is_debit, F.col("amount")).otherwise(0)).alias("total_received"),
    )
    .withColumn("net_flow", F.col("total_received") - F.col("total_spent"))
)
province_summary.write.mode("overwrite").saveAsTable("bns_poc.gold.province_summary")

display(province_summary.orderBy(F.col("total_spent").desc()))
