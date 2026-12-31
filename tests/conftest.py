import datetime as dt
import pathlib
import sys

import pytest
from pyspark.sql import SparkSession

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "scripts"))

from onboard import config, sample, steps  # noqa: E402

AS_OF = dt.date(2026, 12, 31)


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    session = (
        SparkSession.builder.master("local[2]")
        .appName("onboarding-tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("warehouse")))
        # Match Databricks serverless: ANSI SQL on, session time zone UTC.
        .config("spark.sql.ansi.enabled", "true")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture(scope="session")
def contracts():
    return config.load_contracts()


@pytest.fixture(scope="session")
def sample_run(spark, contracts, tmp_path_factory):
    """Every sample dataset onboarded once, as of 31 December 2026."""
    work = tmp_path_factory.mktemp("run")
    env = config.Env(landing_root=str(work / "landing"), checkpoint_root=str(work / "checkpoints"))
    data = sample.write_landing(env.landing_root)
    steps.setup(spark, env)
    entries = {e["dataset"]: e for e in steps.onboard_all(spark, env, contracts, as_of=AS_OF)}
    return {"env": env, "data": data, "entries": entries}
