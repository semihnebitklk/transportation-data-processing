"""Tests run against the real TfL snapshot in data/sample (no network needed)."""

import glob
import os

import pytest

from tfl_pipeline import pipeline as p

SAMPLE = glob.glob(os.path.join(os.path.dirname(__file__), "..", "data", "sample", "*.json"))[0]


@pytest.fixture(scope="session")
def spark():
    return p.get_spark("tfl-tests")


@pytest.fixture(scope="session")
def records():
    return p.load_sample(SAMPLE)


@pytest.fixture(scope="session")
def bronze(spark, records):
    return p.build_bronze(spark, records, "test")


@pytest.fixture(scope="session")
def silver(bronze):
    return p.build_silver(bronze).cache()


def test_bronze_keeps_every_record_and_field(bronze, records):
    assert bronze.count() == len(records)
    for col in ["$type", "timing", "currentLocation", "_batch_id", "_ingested_at"]:
        assert col in bronze.columns


def test_silver_is_flat_and_drops_redundant_columns(silver):
    types = dict(silver.dtypes)
    assert not any(t.startswith("struct") for t in types.values())
    for dropped in ["$type", "modeName", "lineName", "currentLocation", "operationType", "timing"]:
        assert dropped not in silver.columns
    assert types["expected_arrival_utc"] == "timestamp"
    assert types["day"] == "date"


def test_silver_has_unique_prediction_ids(silver):
    assert silver.count() == silver.select("prediction_id").distinct().count()


def test_silver_deduplicates_repeated_batches(spark, records):
    twice = p.build_bronze(spark, records + records, "test")
    assert p.build_silver(twice).count() == len({r["id"] for r in records})


def test_stop_letter_null_string_is_cleaned(silver):
    assert silver.filter("stop_letter = 'null'").count() == 0


def test_gold_line_summary_one_row_per_direction(silver):
    gold = p.build_gold_line_summary(silver)
    assert gold.count() == silver.select("direction").distinct().count()
    row = gold.first()
    assert row["active_buses"] > 0 and row["avg_headway_min"] > 0


def test_gold_stop_activity_covers_all_stops(silver):
    gold = p.build_gold_stop_activity(silver)
    expected = silver.select("stop_id", "direction").distinct().count()
    assert gold.count() == expected
