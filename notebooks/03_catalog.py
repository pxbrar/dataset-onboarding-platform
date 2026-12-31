# Databricks notebook source
# MAGIC %md
# MAGIC # The catalog, the report, and the gate
# MAGIC
# MAGIC Read-only until the last cell, which fails this task if any dataset is held.

# COMMAND ----------

import os
import sys

sys.path.insert(0, os.path.abspath("../src"))

from onboard import config, steps

dbutils.widgets.text("catalog", "onboarding_sample")
dbutils.widgets.dropdown("data", "sample", ["sample", "real"])
catalog = dbutils.widgets.get("catalog")
data = dbutils.widgets.get("data")
env = config.databricks_env(catalog, data)
contracts = config.load_contracts()
print(f"catalog: {catalog}   data: {data}   landing: {env.landing_root}   contracts: {', '.join(contracts)}")

# COMMAND ----------

display(spark.sql(f"""
    SELECT dataset, contract_version, status, reason, rows_published, rows_quarantined, newest_value, freshness, owner, update_frequency
    FROM {catalog}.ops.products ORDER BY dataset"""))

# COMMAND ----------

# MAGIC %md ## The run in plain text, to copy

# COMMAND ----------

from onboard import report

print(report.summary(spark, env))

# COMMAND ----------

# MAGIC %md ## Gate

# COMMAND ----------

steps.gate(spark, env)
print("no dataset is held")
