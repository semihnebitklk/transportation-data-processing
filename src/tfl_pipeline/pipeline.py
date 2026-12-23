"""
TfL bus arrivals -> Medallion pipeline (Bronze / Silver / Gold) in PySpark.

Source: TfL Unified API, live arrival predictions for one bus line
        https://api.tfl.gov.uk/line/{line_id}/arrivals

Each layer is a pure function (DataFrame in -> DataFrame out), so the same code
runs locally, in Google Colab or as tasks of a Databricks Job. Writing is kept
separate (see `write_layer`) so the storage format (Parquet locally, Delta on
Databricks) is a config choice, not a code change.
"""

from __future__ import annotations

import json
import os
import urllib.request
import uuid
from datetime import datetime, timezone
from typing import Dict, List, Optional

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

TFL_URL = "https://api.tfl.gov.uk/line/{line_id}/arrivals"
LONDON_TZ = "Europe/London"

# Two buses at the same stop, in the same direction, less than this many
# minutes apart are counted as "bunched" (a common bus reliability KPI).
BUNCHING_THRESHOLD_MIN = 2.0


# --------------------------------------------------------------------------
# Spark
# --------------------------------------------------------------------------
def get_spark(app_name: str = "TfL_Medallion_Pipeline") -> SparkSession:
    """Return the active session (Databricks/Colab) or build a local one.

    WHY: on Databricks `spark` already exists; building a new one there is
    wrong. Locally we pin the session time zone to UTC so timestamps parse the
    same on every machine; London local time is derived explicitly later.
    """
    spark = SparkSession.getActiveSession()
    if spark is None:
        spark = (
            SparkSession.builder.appName(app_name)
            .master(os.environ.get("SPARK_MASTER", "local[*]"))
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "4")  # small data: avoid 200 tiny tasks
            .config("spark.ui.showConsoleProgress", "false")
            .getOrCreate()
        )
    return spark


# --------------------------------------------------------------------------
# Raw schema
# --------------------------------------------------------------------------
# WHY an explicit schema instead of schema inference:
#  * inference reads the data twice and can guess differently between runs
#    (e.g. an all-empty field becomes NullType one day, string the next);
#  * an explicit contract makes upstream API changes fail loudly in bronze
#    instead of silently breaking silver/gold.
# Everything is kept as STRING in bronze (no casting = no data loss); typing
# happens in silver.
TIMING_SCHEMA = T.StructType(
    [
        T.StructField("$type", T.StringType()),
        T.StructField("countdownServerAdjustment", T.StringType()),
        T.StructField("source", T.StringType()),
        T.StructField("insert", T.StringType()),
        T.StructField("read", T.StringType()),
        T.StructField("sent", T.StringType()),
        T.StructField("received", T.StringType()),
    ]
)

RAW_SCHEMA = T.StructType(
    [
        T.StructField("$type", T.StringType()),
        T.StructField("id", T.StringType()),
        T.StructField("operationType", T.LongType()),
        T.StructField("vehicleId", T.StringType()),
        T.StructField("naptanId", T.StringType()),
        T.StructField("stationName", T.StringType()),
        T.StructField("lineId", T.StringType()),
        T.StructField("lineName", T.StringType()),
        T.StructField("platformName", T.StringType()),
        T.StructField("direction", T.StringType()),
        T.StructField("bearing", T.StringType()),
        T.StructField("tripId", T.StringType()),
        T.StructField("baseVersion", T.StringType()),
        T.StructField("destinationNaptanId", T.StringType()),
        T.StructField("destinationName", T.StringType()),
        T.StructField("timestamp", T.StringType()),
        T.StructField("timeToStation", T.LongType()),
        T.StructField("currentLocation", T.StringType()),
        T.StructField("towards", T.StringType()),
        T.StructField("expectedArrival", T.StringType()),
        T.StructField("timeToLive", T.StringType()),
        T.StructField("modeName", T.StringType()),
        T.StructField("timing", TIMING_SCHEMA),
    ]
)


# --------------------------------------------------------------------------
# Extract
# --------------------------------------------------------------------------
def fetch_arrivals(line_id: str = "244", app_key: Optional[str] = None, timeout: int = 30) -> List[Dict]:
    """Call the TfL API and return the JSON list as-is.

    The API works without a key for light use; set TFL_APP_KEY for higher
    rate limits. Plain urllib keeps the dependency list to just pyspark.
    """
    url = TFL_URL.format(line_id=line_id)
    app_key = app_key or os.environ.get("TFL_APP_KEY")
    if app_key:
        url += f"?app_key={app_key}"
    req = urllib.request.Request(url, headers={"User-Agent": "transportation-data-processing"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        payload = json.loads(resp.read().decode("utf-8"))
    if not isinstance(payload, list):
        raise ValueError(f"Unexpected TfL response: {str(payload)[:200]}")
    return payload


def load_sample(path: str) -> List[Dict]:
    """Load a saved API response (used for offline runs and tests)."""
    with open(path, encoding="utf-8") as f:
        return json.load(f)


# --------------------------------------------------------------------------
# BRONZE: raw, complete, append-only
# --------------------------------------------------------------------------
def build_bronze(spark: SparkSession, records: List[Dict], source: str) -> DataFrame:
    """Raw API records + ingestion metadata. Nothing is dropped or renamed.

    WHAT TO PRESERVE (data integrity) - kept and used downstream:
      * id                 : prediction id, the natural key for de-duplication
      * vehicleId, tripId  : which bus / which journey; needed for headways
      * naptanId, stationName, platformName (stop letter), bearing
                           : where the bus will arrive
      * direction, towards, destinationName : route context
      * expectedArrival, timeToStation, timestamp, timeToLive
                           : the actual prediction and when it was made / expires
      * timing.read / sent / source : lineage of the prediction inside TfL's
                           system; useful to measure feed latency

    WHAT IS REDUNDANT (still stored here, dropped in silver) - verified on
    the real response of 2026-12-23, 242 rows:
      * $type, timing.$type : .NET class names of the API, not data
      * lineName           : always equal to lineId for buses
      * modeName           : constant "bus" because we query one bus line
      * operationType      : constant 1
      * baseVersion        : API build date, constant per call
      * currentLocation, destinationNaptanId : empty in 100% of rows
      * timing.received    : always "0001-01-01T00:00:00Z" (a null placeholder)
      * timing.countdownServerAdjustment, timing.insert : internal clock
                           correction details, no analytical value

    WHY KEEP REDUNDANT FIELDS IN BRONZE AT ALL: bronze is the replayable
    source of truth. If TfL starts filling `currentLocation` tomorrow, we can
    re-run silver over history without calling the API again.
    """
    batch_id = str(uuid.uuid4())
    ingested_at = datetime.now(timezone.utc)
    df = spark.createDataFrame(records, schema=RAW_SCHEMA)
    return (
        df.withColumn("_batch_id", F.lit(batch_id))
        .withColumn("_ingested_at", F.lit(ingested_at).cast("timestamp"))
        .withColumn("_source", F.lit(source))
        .withColumn("_ingest_date", F.to_date("_ingested_at"))  # partition column
    )


# --------------------------------------------------------------------------
# SILVER: typed, flat, clean, de-duplicated
# --------------------------------------------------------------------------
def build_silver(bronze: DataFrame) -> DataFrame:
    """Flatten, drop redundant columns, cast types, derive time columns."""

    ts = lambda c: F.to_timestamp(F.col(c))  # noqa: E731  ISO-8601 'Z' strings -> UTC timestamp

    flat = bronze.select(
        # identifiers
        F.col("id").alias("prediction_id"),
        F.col("lineId").alias("line_id"),
        F.col("vehicleId").alias("vehicle_id"),
        F.col("tripId").alias("trip_id"),
        # stop
        F.col("naptanId").alias("stop_id"),
        F.trim("stationName").alias("stop_name"),
        # TfL sends the literal string "null" when a stop has no letter
        F.when(F.col("platformName").isin("null", ""), None)
        .otherwise(F.col("platformName"))
        .alias("stop_letter"),
        F.col("bearing").cast("int").alias("bearing_deg"),
        # route context
        F.col("direction"),
        F.col("towards"),
        F.col("destinationName").alias("destination_name"),
        # prediction (all UTC)
        ts("expectedArrival").alias("expected_arrival_utc"),
        F.col("timeToStation").cast("int").alias("time_to_station_sec"),
        ts("timestamp").alias("prediction_made_utc"),
        ts("timeToLive").alias("prediction_expires_utc"),
        # flattened nested `timing` struct: struct.field -> timing_field
        ts("timing.read").alias("timing_read_utc"),
        ts("timing.sent").alias("timing_sent_utc"),
        ts("timing.source").alias("timing_source_utc"),
        # lineage
        "_batch_id",
        "_ingested_at",
    )

    # Time transformation: the business works in London local time, not UTC
    # (in summer the two differ by one hour, which moves arrivals across days
    # around midnight). `day` is derived from the expected arrival, because
    # that is the event being analysed; the prediction timestamp is only
    # "when TfL computed it".
    local = F.from_utc_timestamp("expected_arrival_utc", LONDON_TZ)
    enriched = (
        flat.withColumn("expected_arrival_local", local)
        .withColumn("day", F.to_date(local))
        .withColumn("day_name", F.date_format(local, "EEEE"))
        .withColumn("hour", F.hour(local))
        .withColumn("minutes_to_arrival", F.round(F.col("time_to_station_sec") / 60.0, 1))
        .withColumn(
            "feed_latency_sec",
            F.col("prediction_made_utc").cast("double") - F.col("timing_read_utc").cast("double"),
        )
    )

    # Data quality: a prediction without a key, stop, bus or arrival time
    # cannot be used in any gold metric. Negative countdowns are stale.
    valid = enriched.filter(
        F.col("prediction_id").isNotNull()
        & F.col("stop_id").isNotNull()
        & F.col("vehicle_id").isNotNull()
        & F.col("expected_arrival_utc").isNotNull()
        & (F.col("time_to_station_sec") >= 0)
    )

    # De-duplication: when the pipeline runs every few minutes the same
    # prediction id comes back with updated times. Keep the freshest one.
    # (On Databricks this becomes a Delta MERGE on prediction_id.)
    w = Window.partitionBy("prediction_id").orderBy(F.col("prediction_made_utc").desc())
    return valid.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


# --------------------------------------------------------------------------
# GOLD: business tables
# --------------------------------------------------------------------------
def _with_headways(silver: DataFrame) -> DataFrame:
    """Minutes between consecutive buses at the same stop and direction.

    WHY headway: for passengers the question is not "when is one bus coming"
    but "how long do I wait between buses". It is also how TfL itself
    measures high-frequency bus routes (excess wait time).
    """
    w = Window.partitionBy("stop_id", "direction").orderBy("expected_arrival_utc")
    prev = F.lag("expected_arrival_utc").over(w)
    return silver.withColumn(
        "headway_min",
        F.round((F.col("expected_arrival_utc").cast("double") - prev.cast("double")) / 60.0, 1),
    )


def build_gold_stop_activity(silver: DataFrame) -> DataFrame:
    """One row per stop and direction: how busy it is and how long people wait.

    Used for: stop-level density (where are the most buses expected),
    average wait, and bunching hot spots.
    """
    hw = _with_headways(silver)
    return (
        hw.groupBy("day", "line_id", "direction", "stop_id", "stop_name", "stop_letter")
        .agg(
            F.count("*").alias("predicted_arrivals"),
            F.countDistinct("vehicle_id").alias("distinct_buses"),
            F.min("expected_arrival_local").alias("next_arrival_local"),
            F.round(F.min("minutes_to_arrival"), 1).alias("next_bus_in_min"),
            F.round(F.avg("minutes_to_arrival"), 1).alias("avg_minutes_to_arrival"),
            F.round(F.avg("headway_min"), 1).alias("avg_headway_min"),
            F.round(F.max("headway_min"), 1).alias("max_headway_min"),
            F.sum(F.when(F.col("headway_min") < BUNCHING_THRESHOLD_MIN, 1).otherwise(0)).alias(
                "bunched_pairs"
            ),
        )
        .orderBy(F.desc("predicted_arrivals"), "avg_headway_min")
    )


def build_gold_line_summary(silver: DataFrame) -> DataFrame:
    """One row per direction: the KPI card a service manager looks at first."""
    hw = _with_headways(silver)
    return (
        hw.groupBy("day", "line_id", "direction", "destination_name")
        .agg(
            F.countDistinct("vehicle_id").alias("active_buses"),
            F.countDistinct("stop_id").alias("stops_served"),
            F.count("*").alias("predicted_arrivals"),
            F.round(F.avg("headway_min"), 1).alias("avg_headway_min"),
            F.round(F.expr("percentile_approx(headway_min, 0.5)"), 1).alias("median_headway_min"),
            F.round(
                100.0
                * F.sum(F.when(F.col("headway_min") < BUNCHING_THRESHOLD_MIN, 1).otherwise(0))
                / F.count("headway_min"),
                1,
            ).alias("bunching_pct"),
            F.round(F.avg("feed_latency_sec"), 1).alias("avg_feed_latency_sec"),
        )
        .orderBy("direction")
    )


def build_gold_hourly_density(silver: DataFrame) -> DataFrame:
    """Expected arrivals per local hour and direction (demand-side planning)."""
    return (
        silver.groupBy("day", "hour", "line_id", "direction")
        .agg(
            F.count("*").alias("predicted_arrivals"),
            F.countDistinct("vehicle_id").alias("distinct_buses"),
            F.countDistinct("stop_id").alias("stops_served"),
        )
        .orderBy("day", "hour", "direction")
    )


GOLD_BUILDERS = {
    "gold_stop_activity": build_gold_stop_activity,
    "gold_line_summary": build_gold_line_summary,
    "gold_hourly_density": build_gold_hourly_density,
}


# --------------------------------------------------------------------------
# Load
# --------------------------------------------------------------------------
def write_layer(df: DataFrame, path: str, fmt: str = "parquet", mode: str = "overwrite",
                partition_by: Optional[List[str]] = None) -> None:
    """Write a layer. fmt='delta' on Databricks, 'parquet' locally.

    Bronze is appended (history), silver/gold are overwritten here for
    simplicity; on Databricks silver would be a MERGE on prediction_id.
    """
    writer = df.write.format(fmt).mode(mode)
    if partition_by:
        writer = writer.partitionBy(*partition_by)
    writer.save(path)
