# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# MARKDOWN ********************

# # Bronze: every raw file, parsed by merx's own readers
#
# The raw zone lands in `Files/raw/` exactly as the main system keeps it on disk:
# `raw/<provider>/<dataset>/[<partition>/]<fetched_at>__<sha256 prefix>.<ext>`, plus
# files the ingest pipeline fetches, named `<fetched_at>__fabric.<ext>`. This notebook
# parses each file **once** and appends what it holds to two Delta tables:
#
# * `bronze.raw_files`: one row per parsed file (origin, fetched and knowledge time,
#   sha256, release dates, rows), which is also how the next run knows what is new;
# * `bronze.observations`: one row per number in every file, every version of it, in
#   long form `(measure, valid_date, period, value)`, each carrying its file's
#   knowledge time. That is the raw material for point-in-time history.
#
# Parsing uses the `merx` package itself, shipped as a zip and put on the import path
# of the driver and every executor (D-034), so a file means exactly what it means to
# the main system. Each executor task reads one file and runs its contract's reader.
#
# A file's origin is read from the main system's manifest (`Files/meta/`). A
# `__fabric` file is a direct download by definition. Any other file the manifest does
# not know is **skipped and reported**: the main system writes a file before recording
# it, so an unrecorded file is one it never staged either.
#
# Reruns are safe: only files not yet in `bronze.raw_files` are parsed, and their
# observations are deleted before being appended, so a run that died between the two
# writes leaves no duplicates behind. A file that fails to parse is recorded with
# `status = 'failed'` and its error, which quarantines it: the run that first meets it
# fails, after the good files are written, and later runs leave it alone (D-036).

# CELL ********************

import hashlib
import json
import re
import shutil
import sys
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace

from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql import types as T

spark.conf.set("spark.sql.session.timeZone", "UTC")

LAKEHOUSE = "lh_merx"
workspace = notebookutils.runtime.context["currentWorkspaceName"]
ROOT = f"abfss://{workspace}@onelake.dfs.fabric.microsoft.com/{LAKEHOUSE}.Lakehouse"
RAW = f"{ROOT}/Files/raw"
OBSERVATIONS = f"{ROOT}/Tables/bronze/observations"
RAW_FILES = f"{ROOT}/Tables/bronze/raw_files"

# merx's code, contracts and reference files, copied to the driver's local disk.
LOCAL_CODE = "/tmp/merx_code"
shutil.rmtree(LOCAL_CODE, ignore_errors=True)
notebookutils.fs.cp(f"{ROOT}/Files/code", f"file:{LOCAL_CODE}", True)
sys.path.insert(0, f"{LOCAL_CODE}/merx.zip")
spark.sparkContext.addPyFile(f"{LOCAL_CODE}/merx.zip")

from merx.contracts import load_contract

CONTRACTS = {p.stem: load_contract(p) for p in sorted(Path(LOCAL_CODE, "contracts").glob("*.yaml"))}
print(f"{len(CONTRACTS)} contracts")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

manifest = {
    record["path"]: record
    for record in (
        json.loads(r.value)
        for r in spark.read.text(f"{ROOT}/Files/meta/raw_manifest.jsonl").collect()
    )
}

NAME = re.compile(r"^(\d{8}T\d{12})Z__(fabric|[0-9a-f]{12})\.\w+$")


def describe(path):
    """What is known about one raw file before reading it, or why it is skipped."""
    rel = "raw/" + path.split("/Files/raw/", 1)[1]
    parts = rel.split("/")
    if len(parts) not in (4, 5):
        return None, f"{rel}: not raw/<provider>/<dataset>/[<partition>/]<file>"
    dataset = parts[2]
    if dataset not in CONTRACTS:
        return None, f"{rel}: no contract named {dataset}"
    record = manifest.get(rel)
    if record is not None:
        origin = record["origin"]
        fetched = datetime.fromisoformat(record["fetched_at_utc"])
        partition = record["partition"]
    else:
        match = NAME.match(parts[-1])
        if match is None or match.group(2) != "fabric":
            return None, f"{rel}: not in the manifest (never recorded, so never staged)"
        origin = "direct"
        fetched = datetime.strptime(match.group(1), "%Y%m%dT%H%M%S%f")
        partition = parts[3] if len(parts) == 5 else None
    return {
        "raw_path": rel,
        "dataset_id": dataset,
        "provider": parts[1],
        "partition": partition,
        "origin": origin,
        "fetched_at_utc": fetched,
    }, None


listing = (
    spark.read.format("binaryFile")
    .option("recursiveFileLookup", "true")
    .load(RAW)
    .select("path")
    .collect()
)
done = (
    {r.raw_path for r in spark.read.format("delta").load(RAW_FILES).select("raw_path").collect()}
    if DeltaTable.isDeltaTable(spark, RAW_FILES)
    else set()
)

todo, skipped = {}, []
for row in listing:
    meta, reason = describe(row.path)
    if meta is None:
        skipped.append(reason)
    elif meta["raw_path"] not in done:
        todo[row.path] = meta
print(
    f"raw files: {len(listing)}  already parsed: {len(done)}  "
    f"new: {len(todo)}  skipped: {len(skipped)}"
)
for reason in skipped:
    print(f"  skipped {reason}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

FILE_SCHEMA = T.StructType(
    [
        T.StructField("raw_path", T.StringType(), False),
        T.StructField("dataset_id", T.StringType(), False),
        T.StructField("provider", T.StringType(), False),
        T.StructField("partition", T.StringType(), True),
        T.StructField("origin", T.StringType(), False),
        T.StructField("fetched_at_utc", T.TimestampNTZType(), False),
        T.StructField("knowledge_time_utc", T.TimestampNTZType(), False),
        T.StructField("sha256", T.StringType(), False),
        T.StructField("bytes", T.LongType(), False),
        T.StructField("rows", T.LongType(), False),
        T.StructField("release_date", T.DateType(), True),
        T.StructField("next_release_date", T.DateType(), True),
        T.StructField("status", T.StringType(), False),
        T.StructField("error", T.StringType(), True),
    ]
)
OBSERVATION_SCHEMA = T.StructType(
    [
        T.StructField("dataset_id", T.StringType(), False),
        T.StructField("raw_path", T.StringType(), False),
        T.StructField("knowledge_time_utc", T.TimestampNTZType(), False),
        T.StructField("measure", T.StringType(), False),
        T.StructField("valid_date", T.DateType(), False),
        T.StructField("period", T.IntegerType(), False),
        T.StructField("valid_time_utc", T.TimestampNTZType(), True),
        T.StructField("value", T.DoubleType(), True),
    ]
)

contracts_b = spark.sparkContext.broadcast(CONTRACTS)
todo_b = spark.sparkContext.broadcast(todo)


def parse(row):
    """One raw file -> (its raw_files row, its observation rows). Runs on an executor."""
    from merx.engine import formats
    from merx.engine.knowledge import knowledge_time_for

    meta = todo_b.value[row.path]
    content = bytes(row.content)
    common = (meta["raw_path"], meta["dataset_id"], meta["provider"], meta["partition"])
    digest = hashlib.sha256(content).hexdigest()
    try:
        read = formats.read(content, contracts_b.value[meta["dataset_id"]], meta["partition"])
    except Exception as error:  # reported, and fails the run after the good files land
        detail = f"{type(error).__name__}: {error}"[:2000]
        failed = (
            *common,
            meta["origin"],
            meta["fetched_at_utc"],
            meta["fetched_at_utc"],
            digest,
            len(content),
            0,
            None,
            None,
            "failed",
            detail,
        )
        return failed, []
    known = knowledge_time_for(
        SimpleNamespace(origin=meta["origin"], fetched_at_utc=meta["fetched_at_utc"]), read
    )
    observations = [
        (
            meta["dataset_id"],
            meta["raw_path"],
            known,
            o.measure,
            o.valid_date,
            int(o.period),
            o.valid_time_utc,
            None if o.value is None else float(o.value),
        )
        for o in read.observations
    ]
    parsed = (
        *common,
        meta["origin"],
        meta["fetched_at_utc"],
        known,
        digest,
        len(content),
        len(observations),
        read.release_date,
        read.next_release_date,
        "ok",
        None,
    )
    return parsed, observations


if todo:
    results = spark.read.format("binaryFile").load(list(todo)).rdd.map(parse).cache()
    files = spark.createDataFrame(results.map(lambda r: r[0]), FILE_SCHEMA).cache()
    failed = files.where("status = 'failed'").collect()
    good = files.where("status = 'ok'")
    good_paths = [r.raw_path for r in good.select("raw_path").collect()]
    observations = spark.createDataFrame(
        results.filter(lambda r: r[0][12] == "ok").flatMap(lambda r: r[1]), OBSERVATION_SCHEMA
    )
    if good_paths:
        if DeltaTable.isDeltaTable(spark, OBSERVATIONS):
            DeltaTable.forPath(spark, OBSERVATIONS).delete(F.col("raw_path").isin(good_paths))
        observations.write.format("delta").mode("append").partitionBy("dataset_id").save(
            OBSERVATIONS
        )
    # Failed files are recorded too: quarantined, so the next run does not retry a file
    # that will never parse, and this run is the one that fails loudly about them.
    files.write.format("delta").mode("append").save(RAW_FILES)
    print(f"parsed {len(good_paths)} files, {len(failed)} failed")
    for r in failed:
        print(f"  FAILED {r.raw_path}: {r.error}")
    if failed:
        # The first few go in the message itself, which is all a job's failure reason shows.
        detail = "; ".join(f"{r.raw_path}: {r.error[:300]}" for r in failed[:5])
        raise RuntimeError(f"{len(failed)} new raw files failed to parse: {detail}")

summary = (
    spark.read.format("delta")
    .load(RAW_FILES)
    .groupBy("dataset_id")
    .agg(
        F.count("*").alias("files"),
        F.sum("rows").alias("rows"),
        F.sum(F.when(F.col("status") == "failed", 1).otherwise(0)).alias("quarantined"),
    )
    .orderBy("dataset_id")
)
summary.show(100, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
