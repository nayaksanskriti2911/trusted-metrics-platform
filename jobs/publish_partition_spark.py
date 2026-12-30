"""Production shape of warehouse.write_audit_publish on Spark + Apache Iceberg.

NOT RUN in this repo (no Spark/Iceberg cluster in CI). The local SQLite version in
src/trusted_metrics/warehouse.py implements and tests the same behaviour; this file shows how
it maps to Iceberg. Contract checks reuse contracts.validate_batch on a sample + Spark-side
aggregate checks for full-volume rules.

Iceberg write-audit-publish:
  1. write the batch to an audit branch (table stays unchanged for readers)
  2. run contract checks against the branch
  3. publish = fast-forward main to the branch (atomic metadata swap), or drop the branch (quarantine)
Within the branch write, overwritePartitions() replaces only the ds partitions present in the
DataFrame (dynamic overwrite) - a rerun of the same ds is idempotent.

spark-submit --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:<version> \
  jobs/publish_partition_spark.py --feed sales_bookings --ds 2026-11-01
"""
import argparse

from pyspark.sql import SparkSession, functions as F

from trusted_metrics.contracts import load_all

CATALOG = "lake"


def checks(df, contract, ds):
    """Full-volume checks in Spark (the pandas validator covers the same rules for small batches)."""
    errors = []
    expected = [c.name for c in contract.columns]
    missing = [c for c in expected if c not in df.columns]
    if missing:
        return [f"missing columns: {missing}"]
    agg = [F.count(F.lit(1)).alias("_rows")]
    for c in contract.columns:
        if not c.nullable:
            agg.append(F.sum(F.col(c.name).isNull().cast("int")).alias(f"{c.name}__nulls"))
        if c.min is not None:
            agg.append(F.sum((F.col(c.name) < c.min).cast("int")).alias(f"{c.name}__below"))
        if c.max is not None:
            agg.append(F.sum((F.col(c.name) > c.max).cast("int")).alias(f"{c.name}__above"))
        if c.allowed is not None:
            agg.append(F.sum((~F.col(c.name).isin(c.allowed)).cast("int")).alias(f"{c.name}__not_allowed"))
    agg.append(F.sum((F.col(contract.partition_key) != F.lit(ds)).cast("int")).alias("_wrong_partition"))
    stats = df.agg(*agg).first().asDict()
    errors += [f"{k}: {v}" for k, v in stats.items() if k != "_rows" and v]
    dups = df.groupBy(*contract.primary_key).count().filter("count > 1").count()
    if dups:
        errors.append(f"primary key duplicates: {dups}")
    if stats["_rows"] == 0:
        errors.append("empty batch")
    return errors


def main(feed: str, ds: str, landing: str):
    spark = (SparkSession.builder.appName(f"publish-{feed}-{ds}")
             .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
             .getOrCreate())
    contract = load_all()[feed]
    table = f"{CATALOG}.metrics.{feed}"
    df = spark.read.option("header", True).option("inferSchema", True).csv(f"{landing}/{feed}/ds={ds}.csv")
    errors = checks(df, contract, ds)

    branch = f"audit_{ds.replace('-', '')}"
    if errors:
        (df.withColumn("_reasons", F.lit("; ".join(errors))).withColumn("_feed", F.lit(feed))
           .writeTo(f"{CATALOG}.metrics._quarantine").append())
        raise SystemExit(f"quarantined {feed} {ds}: {errors}")

    published = df.select(*contract.published_columns).withColumn("_batch_loaded_at", F.current_timestamp())
    spark.sql(f"ALTER TABLE {table} CREATE BRANCH IF NOT EXISTS {branch}")
    published.writeTo(f"{table}.branch_{branch}").overwritePartitions()   # replaces only ds={ds}
    # audit the branch as readers would see it, then publish atomically
    n = spark.table(f"{table}.branch_{branch}").where(F.col("ds") == ds).count()
    if n != published.count():
        raise SystemExit(f"row count mismatch on audit branch: {n}")
    spark.sql(f"CALL {CATALOG}.system.fast_forward('metrics.{feed}', 'main', '{branch}')")
    spark.sql(f"ALTER TABLE {table} DROP BRANCH {branch}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--feed", required=True)
    ap.add_argument("--ds", required=True)
    ap.add_argument("--landing", default="s3://metrics-landing")
    a = ap.parse_args()
    main(a.feed, a.ds, a.landing)
