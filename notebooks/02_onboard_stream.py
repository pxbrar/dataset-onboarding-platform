# Databricks notebook source
# MAGIC %md
# MAGIC # Onboard the stream datasets
# MAGIC
# MAGIC Auto Loader reads each event feed as a stream and stops when it has caught up. A checkpoint records what has been read.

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

entries = steps.onboard_all(spark, env, contracts, mode="stream")
for e in entries:
    print(f"{e['dataset']}: {e['status']}" + (f" because {e['reason']}" if e["reason"] else "") + f"  (bronze {e['rows_in_bronze']}, quarantined {e['rows_quarantined']}, published {e['rows_published']})")
