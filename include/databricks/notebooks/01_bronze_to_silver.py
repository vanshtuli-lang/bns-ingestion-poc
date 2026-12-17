# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Bronze ➜ Silver
# MAGIC Run by Airflow (`databricks_tour` > `bronze_to_silver`). Cleans the raw CSV data and gives it proper types.

# COMMAND ----------

from pyspark.sql import functions as F

# Customers: tidy up names, emails and province codes.
customers = spark.table("bns_poc.bronze.customers").select(
    "customer_id",
    F.initcap(F.trim("first_name")).alias("first_name"),
    F.initcap(F.trim("last_name")).alias("last_name"),
    F.lower(F.trim("email")).alias("email"),
    F.upper(F.trim("province")).alias("province"),
    "segment",
    F.to_date("customer_since").alias("customer_since"),
)
customers.write.mode("overwrite").saveAsTable("bns_poc.silver.customers")

# Accounts: just type the date.
accounts = spark.table("bns_poc.bronze.accounts").select(
    "account_id", "customer_id", "account_type", "currency", F.to_date("open_date").alias("open_date"), "status"
)
accounts.write.mode("overwrite").saveAsTable("bns_poc.silver.accounts")

# COMMAND ----------

# Transactions: cast types, drop duplicates and bad rows.
# The sample file has a duplicate, a non-numeric amount, a negative amount and an unknown account.
raw = spark.table("bns_poc.bronze.transactions")

transactions = (
    raw.dropDuplicates(["txn_id"])
    .withColumn("amount", F.expr("try_cast(amount AS DECIMAL(18,2))"))  # 'N/A' becomes NULL
    .withColumn("txn_ts", F.to_timestamp("txn_ts"))
    .where("amount > 0")
    .join(accounts.select("account_id"), "account_id")  # keep only known accounts
    .drop("_loaded_at")
)
transactions.write.mode("overwrite").saveAsTable("bns_poc.silver.transactions")

print(f"Transactions: {raw.count()} raw -> {transactions.count()} clean")
