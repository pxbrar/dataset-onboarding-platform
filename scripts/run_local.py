"""Onboard every sample dataset with local Spark, no Databricks needed.

    pip install -r requirements-dev.txt     # needs Java 17 or later
    python scripts/run_local.py
"""
import datetime as dt
import pathlib
import sys
import tempfile

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from pyspark.sql import SparkSession  # noqa: E402

from onboard import config, report, sample, steps  # noqa: E402


def main() -> None:
    work = pathlib.Path(tempfile.mkdtemp(prefix="onboarding-"))
    spark = (
        SparkSession.builder.master("local[2]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.warehouse.dir", str(work / "warehouse"))
        .config("spark.sql.ansi.enabled", "true")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    env = config.Env(landing_root=str(work / "landing"), checkpoint_root=str(work / "checkpoints"))
    sample.write_landing(env.landing_root)
    steps.setup(spark, env)
    steps.onboard_all(spark, env, as_of=dt.date(2026, 12, 31))
    print(report.summary(spark, env))
    steps.gate(spark, env)
    spark.stop()


if __name__ == "__main__":
    main()
