"""Measurements behind the report's choices: DuckDB vs Spark, JSON vs Parquet, at x1 and x100.

Same aggregate everywhere: models per licence category (strictest licence, "missing"
when none). Every dataset is read from S3. The copies live under hf-models/benchmark/,
outside the bronze prefix that dbt reads, so the pipeline never sees them.

Run on Onyxia, from the repository root:
    pip install duckdb==2.0.1 boto3      # once per service
    python src/benchmark.py              # options: --repeats N (default 5), --rebuild
"""

import argparse
import csv
import datetime as dt
import json
import os
import statistics
import sys
import time
from pathlib import Path

import boto3
import duckdb
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, StringType, StructField, StructType

from verify_spark import SEED, s3_settings

BENCH = "hf-models/benchmark"
COPIES = 100
RESULTS = Path("data/benchmark_results.json")

# Only the two fields the aggregate needs, given to both engines (no schema inference).
SCHEMA = StructType([StructField("id", StringType()), StructField("tags", ArrayType(StringType()))])
JSON_COLUMNS = "{id: 'VARCHAR', tags: 'VARCHAR[]'}"

DUCKDB_QUERY = """
with models as (select id, tags from {source}),
licences as (
    select id, substr(tag, length('license:') + 1) as license
    from (select id, unnest(tags) as tag from models)
    where starts_with(tag, 'license:')
),
per_model as (
    select l.id, arg_max(c.category, c.restrictiveness) as category
    from licences as l join seed as c using (license)
    group by l.id
)
select coalesce(p.category, 'missing') as category, count(*) as models
from models as m left join per_model as p using (id)
group by all
"""


def s3_client():
    endpoint = os.environ.get("S3_ENDPOINT_URL") or os.environ.get("AWS_ENDPOINT_URL")
    if not endpoint and os.environ.get("AWS_S3_ENDPOINT"):
        endpoint = f"https://{os.environ['AWS_S3_ENDPOINT']}"
    return boto3.client("s3", endpoint_url=endpoint)


def objects(s3, bucket, prefix):
    """{key: size in bytes} of every object whose key starts with prefix."""
    pages = s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix)
    return {o["Key"]: o["Size"] for page in pages for o in page.get("Contents", [])}


def duckdb_connection():
    """Same S3 access as the dbt profile."""
    con = duckdb.connect()
    con.execute("install httpfs; load httpfs")
    settings = {
        "key_id": os.environ["AWS_ACCESS_KEY_ID"],
        "secret": os.environ["AWS_SECRET_ACCESS_KEY"],
        "session_token": os.environ.get("AWS_SESSION_TOKEN", ""),
        "endpoint": os.environ["AWS_S3_ENDPOINT"],
        "region": "us-east-1",
        "url_style": "path",
    }
    options = ", ".join(f"{k} '{v.replace(chr(39), chr(39) * 2)}'" for k, v in settings.items())
    con.execute(f"create secret (type s3, {options})")
    try:
        con.execute("set enable_external_file_cache = false")  # every run reads S3 again, as Spark does
    except duckdb.Error:
        pass
    return con


def prepare(s3, con, bucket, date, rebuild):
    """Create the benchmark copies once, from the latest snapshot (every field of the API pages).

    Each x100 copy gets distinct ids (id#n), as 100 times more models would have:
    duplicated ids would make the grouping by model, and Parquet's compression,
    unrealistically cheap.
    """
    root = f"s3://{bucket}/{BENCH}"
    if not rebuild and objects(s3, bucket, f"{BENCH}/x100/models.parquet"):  # written last
        return
    print(f"creating the benchmark copies under {root}/ ...", flush=True)
    con.execute(
        "create or replace temp table snapshot as select * from read_json("
        f"'s3://{bucket}/hf-models/bronze/ingest_date={date}/page_*.json', format = 'array', hive_partitioning = false)"
    )
    con.execute(f"copy snapshot to '{root}/x1/models.parquet' (format parquet)")
    for n in range(COPIES):  # one JSON file per copy, written like the API pages (a JSON array)
        con.execute(
            f"copy (select * replace (id || '#{n}' as id, _id || '#{n}' as _id) from snapshot) "
            f"to '{root}/x100/json/copy_{n:03d}.json' (format json, array true)"
        )
    con.execute(
        "copy (select s.* replace (s.id || '#' || t.n as id, s._id || '#' || t.n as _id) "
        f"from snapshot as s, range({COPIES}) as t(n)) to '{root}/x100/models.parquet' (format parquet)"
    )


def duckdb_count(con, fmt, path):
    source = f"read_json('{path}', format = 'array', columns = {JSON_COLUMNS})" if fmt == "json" else f"read_parquet('{path}')"
    return dict(con.execute(DUCKDB_QUERY.format(source=source)).fetchall())


def spark_count(spark, categories, fmt, path):
    if fmt == "json":
        # Folder + file-name filter: given a glob, Spark first looks it up as a folder and logs a stack trace.
        folder, pattern = path.rsplit("/", 1)
        models = spark.read.schema(SCHEMA).option("multiLine", True).option("pathGlobFilter", pattern).json(folder)
    else:
        models = spark.read.parquet(path).select("id", "tags")
    licences = (
        models.select("id", F.explode("tags").alias("tag"))
        .where(F.col("tag").startswith("license:"))
        .select("id", F.regexp_extract("tag", "^license:(.*)$", 1).alias("license"))
    )
    per_model = (
        licences.join(categories, "license")
        .groupBy("id")
        .agg(F.max(F.struct("restrictiveness", "category")).alias("strictest"))
        .select("id", F.col("strictest.category").alias("category"))
    )
    counts = models.select("id").join(per_model, "id", "left").fillna({"category": "missing"}).groupBy("category").count()
    return {r["category"]: r["count"] for r in counts.collect()}


def measure(run, repeats):
    """Run `repeats` times; return (seconds of each run, result of the last run)."""
    seconds = []
    for _ in range(repeats):
        start = time.perf_counter()
        result = run()
        seconds.append(time.perf_counter() - start)
    return seconds, result


def resources():
    """CPU and memory limits of the container (cgroup v2), as seen from inside the service."""
    def read(path):
        try:
            return Path(path).read_text().split()
        except OSError:
            return None

    cpu, memory = read("/sys/fs/cgroup/cpu.max"), read("/sys/fs/cgroup/memory.max")
    return {
        "cpus_visible": os.cpu_count(),
        "cpu_limit": None if not cpu or cpu[0] == "max" else int(cpu[0]) / int(cpu[1]),
        "memory_limit_gib": None if not memory or memory[0] == "max" else round(int(memory[0]) / 2**30, 1),
    }


def summary(seconds):
    return f"{statistics.median(seconds):7.2f} [{min(seconds):.2f}-{max(seconds):.2f}]"


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--repeats", type=int, default=5)
    parser.add_argument("--rebuild", action="store_true", help="recreate the benchmark copies")
    args = parser.parse_args()

    bucket = os.environ.get("LAB_BUCKET_NAME") or os.environ.get("KUBERNETES_NAMESPACE")
    if not bucket:
        sys.exit("Missing bucket: run on Onyxia, or set LAB_BUCKET_NAME.")
    started = dt.datetime.now(dt.UTC)
    print(f"namespace/bucket {bucket}, run at {started:%Y-%m-%d %H:%M:%S} UTC")

    s3 = s3_client()
    bronze = objects(s3, bucket, "hf-models/bronze/")
    date = max(key.split("ingest_date=")[1].split("/")[0] for key in bronze)

    con = duckdb_connection()
    prepare(s3, con, bucket, date, args.rebuild)

    with SEED.open(encoding="utf-8", newline="") as file:
        seed = [(r["license"], r["category"], int(r["restrictiveness"])) for r in csv.DictReader(file)]
    con.execute("create table seed (license varchar, category varchar, restrictiveness integer)")
    con.executemany("insert into seed values (?, ?, ?)", seed)

    start = time.perf_counter()
    builder = SparkSession.builder.appName("benchmark")
    for key, value in s3_settings().items():
        builder = builder.config(key, value)
    spark = builder.getOrCreate()
    spark_startup = time.perf_counter() - start
    spark.sparkContext.setLogLevel("WARN")
    categories = spark.createDataFrame(seed, "license string, category string, restrictiveness int")

    env = {
        **resources(),
        "duckdb": duckdb.__version__,
        "duckdb_threads": con.execute("select current_setting('threads')").fetchone()[0],
        "duckdb_memory_limit": con.execute("select current_setting('memory_limit')").fetchone()[0],
        "spark": spark.version,
        "spark_master": spark.sparkContext.master,
        "spark_parallelism": spark.sparkContext.defaultParallelism,
        "spark_driver_memory": spark.conf.get("spark.driver.memory", "default (1g)"),
        "spark_startup_s": round(spark_startup, 2),
        "snapshot": date,
        "repeats": args.repeats,
    }
    print("resources:", json.dumps(env))

    datasets = [  # (scale, format, S3 key prefix used for the size, path read by both engines)
        ("x1", "json", f"hf-models/bronze/ingest_date={date}/page_", f"hf-models/bronze/ingest_date={date}/page_*.json"),
        ("x1", "parquet", f"{BENCH}/x1/models.parquet", f"{BENCH}/x1/models.parquet"),
        ("x100", "json", f"{BENCH}/x100/json/", f"{BENCH}/x100/json/*.json"),
        ("x100", "parquet", f"{BENCH}/x100/models.parquet", f"{BENCH}/x100/models.parquet"),
    ]
    rows, counts, problems = [], {}, []
    for scale, fmt, prefix, path in datasets:
        files = objects(s3, bucket, prefix)
        print(f"measuring {scale} {fmt} ({len(files)} files) ...", flush=True)
        duck_s, duck = measure(lambda: duckdb_count(con, fmt, f"s3://{bucket}/{path}"), args.repeats)
        spark_s, sparks = measure(lambda: spark_count(spark, categories, fmt, f"s3a://{bucket}/{path}"), args.repeats)
        if duck != sparks:
            problems.append(f"{scale} {fmt}: DuckDB {duck} != Spark {sparks}")
        counts[(scale, fmt)] = duck
        rows.append(
            {"scale": scale, "format": fmt, "files": len(files), "bytes": sum(files.values()),
             "models": sum(duck.values()), "duckdb_s": duck_s, "spark_s": spark_s}
        )
    spark.stop()

    # The x100 copies hold every licence profile 100 times, whatever the format.
    reference = counts[("x1", "json")]
    for (scale, fmt), result in counts.items():
        factor = COPIES if scale == "x100" else 1
        if result != {k: v * factor for k, v in reference.items()}:
            problems.append(f"{scale} {fmt}: counts are not {factor} x the x1 JSON counts")

    # Everything the evidence screenshot needs, in one block.
    print(f"\n=== benchmark, namespace {bucket}: {started:%Y-%m-%d %H:%M:%S} -> "
          f"{dt.datetime.now(dt.UTC):%H:%M:%S} UTC, snapshot {date}, {args.repeats} runs each ===")
    print(f"service: {env['cpu_limit']} CPU, {env['memory_limit_gib']} GiB RAM | DuckDB {env['duckdb']}: "
          f"{env['duckdb_threads']} threads, {env['duckdb_memory_limit']} | Spark {env['spark']}: "
          f"{env['spark_master']}, driver memory {env['spark_driver_memory']}")
    print(f"\n{'scale':<6}{'format':<9}{'files':>6}{'size MB':>10}{'models':>9}"
          f"{'DuckDB s: median [min-max]':>30}{'Spark s: median [min-max]':>30}")
    for r in rows:
        print(f"{r['scale']:<6}{r['format']:<9}{r['files']:>6}{r['bytes'] / 1e6:>10.2f}{r['models']:>9}"
              f"{summary(r['duckdb_s']):>30}{summary(r['spark_s']):>30}")
    print(f"\nSpark session start-up: {spark_startup:.2f} s (not included above).")

    RESULTS.parent.mkdir(exist_ok=True)
    RESULTS.write_text(json.dumps({"environment": env, "measurements": rows}, indent=2), encoding="utf-8")
    print(f"details saved to {RESULTS}")

    for problem in problems:
        print("CHECK FAILED:", problem)
    print("OK: both engines agree on every dataset." if not problems else "FAILED")
    sys.exit(1 if problems else 0)


if __name__ == "__main__":
    main()
