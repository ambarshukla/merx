# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# MARKDOWN ********************

# # Silver: the current build of every dataset
#
# The main system's `staged.<dataset>` table holds the rows of the **newest direct
# download** of a dataset, or of each partition of a partitioned one. Archived copies
# are history, never a substitute for fetching (merx.store.raw). `silver.staged` is the
# same rule over `bronze`, for all datasets in one table partitioned by dataset, and
# is rebuilt whole on every run, so a rerun gives the same table.
#
# **Parity.** If the main system's staged tables were exported to
# `Files/meta/expected_staged.parquet`, every dataset is compared row for row
# (measure, valid_date, period, value; nulls equal to nulls) and the result is written
# to `Files/meta/parity.json`. Any difference fails the run. The export is a fixed
# snapshot, so parity is only meaningful before the ingest pipeline lands newer files;
# after that a dataset with new data is reported as `newer` rather than as a mismatch.

# CELL ********************

import json

from pyspark.sql import functions as F

spark.conf.set("spark.sql.session.timeZone", "UTC")

LAKEHOUSE = "lh_merx"
workspace = notebookutils.runtime.context["currentWorkspaceName"]
ROOT = f"abfss://{workspace}@onelake.dfs.fabric.microsoft.com/{LAKEHOUSE}.Lakehouse"

raw_files = spark.read.format("delta").load(f"{ROOT}/Tables/bronze/raw_files")
observations = spark.read.format("delta").load(f"{ROOT}/Tables/bronze/observations")

newest = (
    raw_files.where("origin = 'direct' AND status = 'ok'")
    .withColumn("partition_key", F.coalesce("partition", F.lit("")))
    .groupBy("dataset_id", "partition_key")
    .agg(F.max_by("raw_path", "fetched_at_utc").alias("raw_path"))
    .select("raw_path")
)
staged = observations.join(newest, "raw_path")
staged.write.format("delta").mode("overwrite").option("overwriteSchema", "true").partitionBy(
    "dataset_id"
).save(f"{ROOT}/Tables/silver/staged")

staged = spark.read.format("delta").load(f"{ROOT}/Tables/silver/staged")
staged.groupBy("dataset_id").agg(
    F.count("*").alias("rows"), F.countDistinct("raw_path").alias("files")
).orderBy("dataset_id").show(100, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

EXPECTED = f"{ROOT}/Files/meta/expected_staged.parquet"
KEY = ["dataset_id", "measure", "valid_date", "period", "value"]

if notebookutils.fs.exists(EXPECTED):
    expected = spark.read.parquet(EXPECTED).select(*KEY)
    actual = staged.select(*KEY)
    # exceptAll compares whole rows with nulls equal to nulls, and keeps duplicates,
    # so a row staged twice on one side is a difference too.
    only_fabric = actual.exceptAll(expected).groupBy("dataset_id").count()
    only_expected = expected.exceptAll(actual).groupBy("dataset_id").count()
    counts = {
        "fabric": dict(actual.groupBy("dataset_id").count().collect()),
        "expected": dict(expected.groupBy("dataset_id").count().collect()),
        "only_fabric": dict(only_fabric.collect()),
        "only_expected": dict(only_expected.collect()),
    }
    # A dataset whose newest file arrived after the snapshot is newer, not wrong.
    snapshot = (
        raw_files.where("raw_path NOT LIKE '%\\_\\_fabric.%'")
        .agg(F.max("fetched_at_utc"))
        .first()[0]
    )
    newer = {
        r.dataset_id
        for r in raw_files.where(F.col("fetched_at_utc") > F.lit(snapshot))
        .select("dataset_id")
        .distinct()
        .collect()
    }
    datasets = sorted(set(counts["fabric"]) | set(counts["expected"]))
    result = []
    for d in datasets:
        diff = counts["only_fabric"].get(d, 0) + counts["only_expected"].get(d, 0)
        status = "match" if diff == 0 else ("newer" if d in newer else "mismatch")
        result.append(
            {
                "dataset_id": d,
                "fabric_rows": counts["fabric"].get(d, 0),
                "expected_rows": counts["expected"].get(d, 0),
                "only_fabric": counts["only_fabric"].get(d, 0),
                "only_expected": counts["only_expected"].get(d, 0),
                "status": status,
            }
        )
    notebookutils.fs.put(f"{ROOT}/Files/meta/parity.json", json.dumps(result, indent=1), True)
    tally = {s: sum(r["status"] == s for r in result) for s in ("match", "newer", "mismatch")}
    print(f"parity: {tally}")
    for r in result:
        if r["status"] != "match":
            print(f"  {r}")
    if tally["mismatch"]:
        raise RuntimeError(f"{tally['mismatch']} datasets differ from the main system")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
