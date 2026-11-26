"""Shared Bronze-layer helpers: technical metadata, source checks and idempotent Delta writes."""
 
from __future__ import annotations
 
from datetime import date
 
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType
 
from spark_jobs.common.spark_session import get_lakehouse_root, get_landing_root, join_path
 
CORRUPT_RECORD_COL = "_corrupt_record"
 
# PERMISSIVE + _corrupt_record = zero silent data loss: unparseable rows are kept as raw text.
CSV_OPTIONS = {
    "header": "true",
    "mode": "PERMISSIVE",
    "columnNameOfCorruptRecord": CORRUPT_RECORD_COL,
}
JSONL_OPTIONS = {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": CORRUPT_RECORD_COL}
JSON_ARRAY_OPTIONS = {**JSONL_OPTIONS, "multiLine": "true"}
 
 
def string_schema(*columns: str) -> StructType:
    """All-string schema (lossless for CSV; typing/casting happens in Silver)."""
    return StructType([StructField(name, StringType(), True) for name in columns])
 
 
def with_corrupt_record(schema: StructType) -> StructType:
    """Append the `_corrupt_record` column used by PERMISSIVE CSV/JSON parsing."""
    return StructType([*schema.fields, StructField(CORRUPT_RECORD_COL, StringType(), True)])
 
 
def validate_batch_date(batch_date: str) -> date:
    """Fail fast on anything that is not `YYYY-MM-DD` (also guards the replaceWhere SQL)."""
    return date.fromisoformat(batch_date)
 
 
def path_exists(spark: SparkSession, path: str) -> bool:
    """Check a path via Hadoop FileSystem (works for local paths and s3a:// URIs)."""
    jvm = spark.sparkContext._jvm
    hadoop_path = jvm.org.apache.hadoop.fs.Path(path)
    fs = hadoop_path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    return bool(fs.exists(hadoop_path))
 
 
def add_bronze_metadata(df: DataFrame, batch_date: str) -> DataFrame:
    """Append standardized Bronze technical columns."""
    return (
        df.withColumn("_batch_date", F.to_date(F.lit(batch_date)))
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.input_file_name())
    )
 
 
def _read(
    spark: SparkSession,
    path: str,
    fmt: str,
    schema: StructType | None,
    options: dict[str, str] | None,
) -> DataFrame:
    reader = spark.read.format(fmt).options(**(options or {}))
    if schema is not None:
        reader = reader.schema(schema)
    return reader.load(path)
 
 
def ingest_full_load(
    spark: SparkSession,
    *,
    dataset: str,
    file_name: str,
    fmt: str,
    schema: StructType | None,
    options: dict[str, str] | None,
    batch_date: str,
    landing_root: str | None = None,
    lakehouse_root: str | None = None,
) -> int:
    """Ingest a full-load file and overwrite `bronze/<dataset>` (idempotent snapshot)."""
    validate_batch_date(batch_date)
    source = join_path(get_landing_root(landing_root), dataset, file_name)
    target = join_path(get_lakehouse_root(lakehouse_root), "bronze", dataset)
    if not path_exists(spark, source):
        raise FileNotFoundError(f"Missing full-load source file: {source}")
 
    df = add_bronze_metadata(_read(spark, source, fmt, schema, options), batch_date)
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(target)
 
    count = spark.read.format("delta").load(target).count()
    print(f"[bronze] {dataset} (full load) batch_date={batch_date}: {count} rows")
    return count
 
 
def ingest_daily_partition(
    spark: SparkSession,
    *,
    dataset: str,
    extension: str,
    fmt: str,
    schema: StructType | None,
    options: dict[str, str] | None,
    batch_date: str,
    landing_root: str | None = None,
    lakehouse_root: str | None = None,
    required: bool = True,
) -> int:
    """Ingest `<dataset>/date=<batch_date>/part-000.<ext>` replacing only that `_batch_date`."""
    validate_batch_date(batch_date)
    source = join_path(
        get_landing_root(landing_root), dataset, f"date={batch_date}", f"part-000.{extension}"
    )
    target = join_path(get_lakehouse_root(lakehouse_root), "bronze", dataset)
 
    if not path_exists(spark, source):
        if required:
            raise FileNotFoundError(f"Missing mandatory daily source file: {source}")
        print(f"[bronze] {dataset} batch_date={batch_date}: no source file, skipped")
        return 0
 
    df = add_bronze_metadata(_read(spark, source, fmt, schema, options), batch_date)
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"_batch_date = DATE'{batch_date}'")
        .partitionBy("_batch_date")
        .save(target)
    )
 
    count = (
        spark.read.format("delta")
        .load(target)
        .where(F.col("_batch_date") == F.lit(batch_date).cast("date"))
        .count()
    )
    print(f"[bronze] {dataset} batch_date={batch_date}: {count} rows")
    return count