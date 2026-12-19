# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# MARKDOWN ********************

# # Point-in-time history: every version of every value, and when it was known
#
# The main system replays each dataset's raw files one by one in Python
# (`merx.engine.pit.replay`). Here the same replay is written as set operations over
# `bronze.observations`, so it runs on Spark across every dataset at once (D-039):
#
# 1. Number each dataset's readable files in fetch order, per partition (`seq`).
# 2. For each key `(dataset, partition, measure, valid_date, period)`, look at the
#    previous file that held it. A **new version starts** where there is none, where
#    the key skipped a file (it was withdrawn, then came back), or where the value
#    differs. NULL is a value like any other, so the comparison is null-safe (`<=>`).
# 3. A version ends at the next file: `revised` if that file holds the key with a new
#    value, `withdrawn` if it does not hold the key at all. A version still held by
#    the newest file of its partition is current (`known_to_utc` empty).
#
# Every time is a knowledge time from bronze (D-029). Like the main system, the replay
# **stops** if a correction would put files out of knowledge order, rather than guess.
# Quarantined files (D-036) are left out, as the main system now leaves out files its
# readers reject (D-037).
#
# The result replaces `silver.pit`. When the main system's replay of the same raw
# files is present (`Files/meta/expected_pit.parquet`), the history built from those
# files alone is compared with it row for row and the result written to
# `Files/meta/pit_parity.json`.

# CELL ********************

import json

from pyspark.sql import Window
from pyspark.sql import functions as F

spark.conf.set("spark.sql.session.timeZone", "UTC")

LAKEHOUSE = "lh_merx"
workspace = notebookutils.runtime.context["currentWorkspaceName"]
ROOT = f"abfss://{workspace}@onelake.dfs.fabric.microsoft.com/{LAKEHOUSE}.Lakehouse"
OBSERVATIONS = f"{ROOT}/Tables/bronze/observations"
RAW_FILES = f"{ROOT}/Tables/bronze/raw_files"
PIT = f"{ROOT}/Tables/silver/pit"
EXPECTED = f"{ROOT}/Files/meta/expected_pit.parquet"

KEY = ["dataset_id", "partition_key", "measure", "valid_date", "period"]
COLUMNS = [
    "dataset_id",
    "measure",
    "valid_date",
    "period",
    "valid_time_utc",
    "value",
    "known_from_utc",
    "known_to_utc",
    "ended_by",
    "raw_path",
    "origin",
]

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


def replay(files, observations):
    """Every version of every value from the given raw files (rows of bronze.raw_files)."""
    files = files.withColumn("partition_key", F.coalesce("partition", F.lit("")))

    # The main system's order: fetch time, then path, across the whole dataset. A
    # knowledge time earlier than the file before it would make that order wrong.
    in_fetch_order = Window.partitionBy("dataset_id").orderBy("fetched_at_utc", "raw_path")
    disorder = (
        files.withColumn("before", F.lag("knowledge_time_utc").over(in_fetch_order))
        .withColumn("before_path", F.lag("raw_path").over(in_fetch_order))
        .filter(F.col("knowledge_time_utc") < F.col("before"))
        .select("raw_path", "knowledge_time_utc", "before_path", "before")
        .limit(5)
        .collect()
    )
    if disorder:
        raise RuntimeError(f"replay needs knowledge order; out of order: {disorder}")

    per_partition = Window.partitionBy("dataset_id", "partition_key").orderBy(
        "fetched_at_utc", "raw_path"
    )
    files = files.withColumn("seq", F.row_number().over(per_partition))
    newest = files.groupBy("dataset_id", "partition_key").agg(F.max("seq").alias("newest_seq"))
    known_at = files.select(
        "dataset_id",
        "partition_key",
        F.col("seq").alias("end_seq"),
        F.col("knowledge_time_utc").alias("known_to_utc"),
    )

    held = observations.drop("knowledge_time_utc").join(
        files.select(
            "dataset_id", "raw_path", "partition_key", "seq", "origin", "knowledge_time_utc"
        ),
        ["dataset_id", "raw_path"],
    )
    along_key = Window.partitionBy(*KEY).orderBy("seq")
    starts = (
        F.lag("seq").over(along_key).isNull()
        | (F.lag("seq").over(along_key) != F.col("seq") - 1)
        | ~F.col("value").eqNullSafe(F.lag("value").over(along_key))
    )
    held = (
        held.withColumn("starts", starts.cast("int"))
        .withColumn("next_seq", F.lead("seq").over(along_key))
        .withColumn(
            "version",
            F.sum("starts").over(along_key.rowsBetween(Window.unboundedPreceding, 0)),
        )
    )
    versions = held.groupBy(*KEY, "version").agg(
        F.min_by(
            F.struct("valid_time_utc", "value", "knowledge_time_utc", "raw_path", "origin"),
            "seq",
        ).alias("first"),
        F.max("seq").alias("last_seq"),
        F.max_by("next_seq", "seq").alias("next_seq"),
    )
    versions = versions.join(newest, ["dataset_id", "partition_key"]).withColumn(
        "ended_by",
        F.when(F.col("next_seq") == F.col("last_seq") + 1, F.lit("revised")).when(
            F.col("last_seq") < F.col("newest_seq"), F.lit("withdrawn")
        ),
    )
    versions = versions.withColumn(
        "end_seq", F.when(F.col("ended_by").isNotNull(), F.col("last_seq") + 1)
    ).join(known_at, ["dataset_id", "partition_key", "end_seq"], "left")
    return versions.select(
        "dataset_id",
        F.col("partition_key").alias("partition"),
        "measure",
        "valid_date",
        "period",
        F.col("first.valid_time_utc").alias("valid_time_utc"),
        F.col("first.value").alias("value"),
        F.col("first.knowledge_time_utc").alias("known_from_utc"),
        "known_to_utc",
        "ended_by",
        F.col("first.raw_path").alias("raw_path"),
        F.col("first.origin").alias("origin"),
    )


files = spark.read.format("delta").load(RAW_FILES).filter("status = 'ok'")
observations = spark.read.format("delta").load(OBSERVATIONS)

pit = replay(files, observations)
(
    pit.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .partitionBy("dataset_id")
    .save(PIT)
)
pit = spark.read.format("delta").load(PIT)
summary = pit.groupBy("dataset_id").agg(
    F.count("*").alias("versions"),
    F.sum(F.when(F.col("ended_by") == "revised", 1).otherwise(0)).alias("revised"),
    F.sum(F.when(F.col("ended_by") == "withdrawn", 1).otherwise(0)).alias("withdrawn"),
)
print(f"silver.pit: {pit.count():,} versions")
summary.orderBy("dataset_id").show(50, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Parity: the history of the files the main system had, against its own replay of them.
if notebookutils.fs.exists(EXPECTED):
    expected = spark.read.parquet(EXPECTED)
    for name in ("valid_time_utc", "known_from_utc", "known_to_utc"):
        expected = expected.withColumn(name, F.col(name).cast("timestamp_ntz"))
    expected = expected.withColumn("period", F.col("period").cast("int")).select(*COLUMNS)
    snapshot_files = files.filter(~F.col("raw_path").contains("__fabric"))
    fabric = replay(snapshot_files, observations).select(*COLUMNS)

    only_fabric = fabric.exceptAll(expected).groupBy("dataset_id").count()
    only_expected = expected.exceptAll(fabric).groupBy("dataset_id").count()
    counts = {
        "fabric": dict(fabric.groupBy("dataset_id").count().collect()),
        "expected": dict(expected.groupBy("dataset_id").count().collect()),
        "only_fabric": dict(only_fabric.collect()),
        "only_expected": dict(only_expected.collect()),
    }
    result = []
    for d in sorted(set(counts["fabric"]) | set(counts["expected"])):
        diff = counts["only_fabric"].get(d, 0) + counts["only_expected"].get(d, 0)
        result.append(
            {
                "dataset_id": d,
                "fabric_rows": counts["fabric"].get(d, 0),
                "expected_rows": counts["expected"].get(d, 0),
                "only_fabric": counts["only_fabric"].get(d, 0),
                "only_expected": counts["only_expected"].get(d, 0),
                "status": "match" if diff == 0 else "mismatch",
            }
        )
    notebookutils.fs.put(f"{ROOT}/Files/meta/pit_parity.json", json.dumps(result, indent=1), True)
    mismatched = [r for r in result if r["status"] != "match"]
    print(f"pit parity: {len(result) - len(mismatched)}/{len(result)} datasets match")
    for r in mismatched:
        print(f"  {r}")
    if mismatched:
        raise RuntimeError(f"{len(mismatched)} datasets' history differs from the main system")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
