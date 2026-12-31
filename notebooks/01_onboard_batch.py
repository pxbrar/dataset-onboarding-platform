# Databricks notebook source
# MAGIC %md
# MAGIC # Onboard the batch datasets
# MAGIC
# MAGIC For each batch contract: load the files the ledger has not seen, type and check every record, quarantine what fails, rebuild the published table and describe it.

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

entries = steps.onboard_all(spark, env, contracts, mode="batch")
for e in entries:
    print(f"{e['dataset']}: {e['status']}" + (f" because {e['reason']}" if e["reason"] else "") + f"  (files {e['files_this_run']}, bronze {e['rows_in_bronze']}, quarantined {e['rows_quarantined']}, published {e['rows_published']})")
