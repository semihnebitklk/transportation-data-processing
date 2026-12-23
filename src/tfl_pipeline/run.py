"""
Run the full pipeline end to end.

    python -m tfl_pipeline.run                     # live TfL API
    python -m tfl_pipeline.run --sample data/sample/line_244_arrivals_2026-12-23T1948Z.json
    python -m tfl_pipeline.run --line 25 --format delta --output /Volumes/main/tfl/lake
"""

from __future__ import annotations

import argparse
import os

from tfl_pipeline import pipeline as p


def main() -> None:
    ap = argparse.ArgumentParser(description="TfL arrivals -> bronze/silver/gold")
    ap.add_argument("--line", default="244", help="TfL line id (default 244)")
    ap.add_argument("--sample", help="Use a saved API response instead of calling the API")
    ap.add_argument("--output", default="output/lake", help="Root folder for the three layers")
    ap.add_argument("--format", default="parquet", choices=["parquet", "delta"])
    args = ap.parse_args()

    spark = p.get_spark()

    if args.sample:
        records, source = p.load_sample(args.sample), f"file:{os.path.basename(args.sample)}"
    else:
        records, source = p.fetch_arrivals(args.line), p.TFL_URL.format(line_id=args.line)
    print(f"Extracted {len(records)} predictions from {source}")

    bronze = p.build_bronze(spark, records, source)
    p.write_layer(bronze, f"{args.output}/bronze/arrivals", args.format, mode="append",
                  partition_by=["_ingest_date"])

    silver = p.build_silver(bronze).cache()
    p.write_layer(silver, f"{args.output}/silver/arrivals", args.format)
    print(f"Silver: {silver.count()} clean predictions")

    for name, build in p.GOLD_BUILDERS.items():
        gold = build(silver)
        p.write_layer(gold, f"{args.output}/gold/{name}", args.format)
        print(f"\n== {name} ==")
        gold.show(10, truncate=False)


if __name__ == "__main__":
    main()
