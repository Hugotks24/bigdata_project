"""Independent check of the gold licence overview with Spark.

Recounts the models and their 30-day downloads per licence category straight from
the bronze API pages (not from silver, not with dbt) and compares both with
gold_license_overview.parquet. Exits with code 1 if anything differs.

Run from the repository root:
    python src/verify_spark.py --target onyxia   # bronze and gold on S3
    python src/verify_spark.py                   # local data/ folder
"""

import argparse
import csv
import datetime as dt
import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, LongType, StringType, StructField, StructType

SEED = Path(__file__).resolve().parent / "dbt" / "seeds" / "license_categories.csv"

# Only the fields the check needs; the other API fields are ignored.
BRONZE_SCHEMA = StructType(
    [
        StructField("id", StringType()),
        StructField("downloads", LongType()),
        StructField("tags", ArrayType(StringType())),
    ]
)


def locations(target):
    """Return (bronze folder, gold overview file) for the chosen target."""
    if target == "local":
        return "data/raw", "data/gold_license_overview.parquet"
    bucket = os.environ.get("LAB_BUCKET_NAME") or os.environ.get("KUBERNETES_NAMESPACE")
    if not bucket:
        sys.exit("Missing bucket: run on Onyxia, or set LAB_BUCKET_NAME.")
    root = f"s3a://{bucket}/hf-models"
    return f"{root}/bronze", f"{root}/gold/gold_license_overview.parquet"


def s3_settings():
    """Same S3 access as ingest.py and the dbt profile: endpoint from the environment, path-style URLs.

    Without path-style URLs, Spark calls https://<bucket>.<endpoint>/, a host name
    that the platform's TLS certificate does not cover.
    """
    endpoint = os.environ.get("S3_ENDPOINT_URL") or os.environ.get("AWS_ENDPOINT_URL")
    if not endpoint and os.environ.get("AWS_S3_ENDPOINT"):
        endpoint = f"https://{os.environ['AWS_S3_ENDPOINT']}"
    settings = {"spark.hadoop.fs.s3a.path.style.access": "true"}
    if endpoint:
        settings["spark.hadoop.fs.s3a.endpoint"] = endpoint
    return settings


def recount(spark, bronze):
    """Count the models and sum their downloads per licence category, from the latest bronze snapshot."""
    pages = (
        spark.read.schema(BRONZE_SCHEMA)
        .option("multiLine", True)  # each page is one JSON array, not one object per line
        .option("mode", "FAILFAST")  # a malformed page stops the check
        .option("pathGlobFilter", "page_*.json")  # skip manifest.json
        .json(bronze)  # ingest_date=... folders become an ingest_date column
    )
    latest = pages.agg(F.max("ingest_date")).first()[0]
    models = pages.where(F.col("ingest_date") == latest)

    # Same model twice (pages shifting during the extraction): keep its most downloaded row.
    by_downloads = Window.partitionBy("id").orderBy(F.col("downloads").desc())
    models = models.withColumn("nth", F.row_number().over(by_downloads)).where(F.col("nth") == 1)

    # One row per (model, licence) from the "license:xxx" tags.
    licences = (
        models.select("id", F.explode("tags").alias("tag"))
        .where(F.col("tag").startswith("license:"))
        .select("id", F.regexp_extract("tag", "^license:(.*)$", 1).alias("license"))
    )

    with SEED.open(encoding="utf-8", newline="") as file:
        seed = [(r["license"], r["category"], int(r["restrictiveness"])) for r in csv.DictReader(file)]
    categories = spark.createDataFrame(seed, "license string, category string, restrictiveness int")

    unclassified = [r.license for r in licences.join(categories, "license", "left_anti").distinct().collect()]
    if unclassified:
        sys.exit(f"Licence tags missing from the seed: {sorted(unclassified)}")

    # Several licences on one model: keep the one with the highest restrictiveness.
    per_model = (
        licences.join(categories, "license")
        .groupBy("id")
        .agg(F.max(F.struct("restrictiveness", "category")).alias("strictest"))
        .select("id", F.col("strictest.category").alias("category"))
    )

    # No licence tag at all: "missing".
    counts = (
        models.select("id", "downloads")
        .join(per_model, "id", "left")
        .fillna({"category": "missing"})
        .groupBy("category")
        .agg(F.count("*").alias("models"), F.sum("downloads").alias("downloads"))
    )
    return str(latest), {r["category"]: (r["models"], int(r["downloads"])) for r in counts.collect()}


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--target", choices=["local", "onyxia"], default="local")
    args = parser.parse_args()

    bronze, gold_path = locations(args.target)
    builder = SparkSession.builder.appName("verify-licence-overview")
    if args.target == "onyxia":
        for key, value in s3_settings().items():
            builder = builder.config(key, value)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    print(f"run at {dt.datetime.now(dt.UTC):%Y-%m-%d %H:%M:%S} UTC, Spark {spark.version}")
    snapshot, spark_counts = recount(spark, bronze)
    print(f"bronze: {bronze} (latest ingest_date={snapshot})")
    print(f"gold:   {gold_path}\n")

    gold = spark.read.parquet(gold_path).collect()
    gold_counts = {r["license_category"]: (r["models"], int(r["downloads_30d"])) for r in gold}
    gold_dates = {str(r["ingest_date"]) for r in gold}

    ok = gold_dates == {snapshot}
    if not ok:
        print(f"MISMATCH: gold was built from ingest_date {sorted(gold_dates)}, bronze latest is {snapshot}")

    # Models and 30-day downloads per category: the downloads back the report's download shares.
    print(f"{'category':<16}{'spark':>7}{'gold':>7}{'spark downloads':>17}{'gold downloads':>17}")
    for category in sorted(set(spark_counts) | set(gold_counts)):
        mine, theirs = spark_counts.get(category, (0, 0)), gold_counts.get(category, (0, 0))
        ok &= mine == theirs
        print(f"{category:<16}{mine[0]:>7}{theirs[0]:>7}{mine[1]:>17}{theirs[1]:>17}"
              f"{'' if mine == theirs else '  <- differs'}")
    totals = [sum(v[i] for v in counts.values()) for counts in (spark_counts, gold_counts) for i in (0, 1)]
    print(f"{'total':<16}{totals[0]:>7}{totals[2]:>7}{totals[1]:>17}{totals[3]:>17}\n")

    spark.stop()
    print("OK: Spark and gold agree." if ok else "FAILED: Spark and gold disagree.")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
