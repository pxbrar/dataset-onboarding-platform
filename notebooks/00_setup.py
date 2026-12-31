# Databricks notebook source
# MAGIC %md
# MAGIC # Setup: schemas, landing volumes, one folder per contract
# MAGIC
# MAGIC Run once per catalog. Safe to run again.
# MAGIC
# MAGIC Before running, create the catalog in Catalog Explorer (default storage): `onboarding_sample` for the invented sample, `onboarding` for real files.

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

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.landing COMMENT 'Files exactly as their publishers sent them.'")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.landing.raw")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.landing.checkpoints")
steps.setup(spark, env)
for contract in contracts.values():
    os.makedirs(f"{env.landing_root}/{contract['source']['landing']}", exist_ok=True)

if data == "sample":
    from onboard import sample

    written = sample.write_landing(env.landing_root)
    print("sample files:", {name: len(files) for name, files in written.items()})

for contract in contracts.values():
    folder = f"{env.landing_root}/{contract['source']['landing']}"
    print(folder, len(os.listdir(folder)), "files")
