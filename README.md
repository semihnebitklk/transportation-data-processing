# Transportation Data Processing — TfL Bus Arrivals Medallion Pipeline (PySpark)

[![CI](https://github.com/semihnebitklk/transportation-data-processing/actions/workflows/ci.yml/badge.svg)](https://github.com/semihnebitklk/transportation-data-processing/actions/workflows/ci.yml)
[![Open In Colab](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/semihnebitklk/transportation-data-processing/blob/main/notebooks/tfl_medallion_pipeline.ipynb)

An end-to-end PySpark pipeline that pulls **live bus arrival predictions** from the [Transport for London Unified API](https://api.tfl.gov.uk/line/244/arrivals) and turns them into business-ready tables using the **Medallion Architecture** (Bronze → Silver → Gold).

It answers the questions a bus service manager would ask: *How many buses are running? How long do passengers wait between buses? Which stops are busiest? Are buses bunching?*

Originally built as a data engineering case study, then extended with tests, CI and a CLI so the same code runs in a notebook, locally and on Databricks.

---

## Architecture

```mermaid
flowchart LR
    API["TfL Unified API<br/>/line/244/arrivals<br/>(nested JSON)"] -->|fetch_arrivals| B

    subgraph Lakehouse
      B["🥉 Bronze<br/>raw records, every field<br/>+ _batch_id, _ingested_at<br/>append-only"]
      S["🥈 Silver<br/>flattened, typed, cleaned<br/>London-time day / hour<br/>deduplicated on prediction_id"]
      G1["🥇 gold_line_summary"]
      G2["🥇 gold_stop_activity"]
      G3["🥇 gold_hourly_density"]
      B --> S --> G1 & G2 & G3
    end

    G1 & G2 & G3 --> BI["Dashboards / analysts"]
```

| Layer | Contents | Design decision |
|---|---|---|
| **Bronze** | Raw API records, nothing dropped, plus ingestion metadata | Explicit schema instead of inference, so an API change fails loudly here. Kept complete so silver can be rebuilt from history. |
| **Silver** | 26 flat, typed columns | Nested `timing` struct flattened, redundant fields dropped, ISO strings cast to timestamps, `day` / `hour` derived in **London local time**, invalid rows filtered, duplicates removed (freshest prediction wins). |
| **Gold** | 3 aggregated tables | Built around **headway** (minutes between consecutive buses at a stop), the metric TfL itself uses for high-frequency routes. |

## Results on real data

Snapshot of route 244 taken on **23 Dec 2026 at 19:48 London time**: 242 predictions, 11 buses, 86 stops ([raw file](data/sample/)).

**`gold_line_summary`**

| direction | destination | active buses | stops | avg headway | median headway | bunching | feed latency |
|---|---|---|---|---|---|---|---|
| inbound | Woolwich Common, Queen Elizabeth Hospital | 7 | 44 | 11.1 min | 11.9 min | 0 % | 12.7 s |
| outbound | Abbey Wood | 7 | 42 | 9.3 min | 9.3 min | 0 % | 11.7 s |

![Headway distribution](docs/headway_distribution.png)

**Reading it:** a bus comes every ~9–12 minutes, with no bunching at this point in the evening. Outbound runs slightly more frequently. A handful of 2–5 minute gaps show where buses are starting to close up; tracked over a day, those stops are where bunching would appear first.

## What is kept, what is redundant

Decided by profiling every column of the real response (see the notebook), not by guessing:

| Keep (used downstream) | Drop in silver (redundant) | Why redundant |
|---|---|---|
| `id` → natural key for dedup | `$type`, `timing.$type` | .NET class names, not data |
| `vehicleId`, `tripId` | `lineName` | always equal to `lineId` |
| `naptanId`, `stationName`, `platformName` (stop letter), `bearing` | `modeName`, `operationType`, `baseVersion` | constant in every row |
| `direction`, `towards`, `destinationName` | `currentLocation`, `destinationNaptanId` | 100 % empty |
| `expectedArrival`, `timeToStation`, `timestamp`, `timeToLive` | `timing.received` | always the placeholder `0001-01-01` |
| `timing.read / sent / source` (feed latency) | `timing.insert`, `timing.countdownServerAdjustment` | internal clock details |

Redundant fields stay in **bronze**. If TfL starts populating `currentLocation`, silver can be rebuilt without calling the API again.

## Run it

**Google Colab:** click the badge above and run all cells. It fetches live data.

**Locally** (Python 3.9+, Java 11/17):

```bash
git clone https://github.com/semihnebitklk/transportation-data-processing.git
cd transportation-data-processing
pip install -r requirements.txt

# live API
PYTHONPATH=src python -m tfl_pipeline.run

# offline, on the saved real snapshot
PYTHONPATH=src python -m tfl_pipeline.run --sample data/sample/line_244_arrivals_2026-12-23T1948Z.json

# any other line
PYTHONPATH=src python -m tfl_pipeline.run --line 25

pytest -q   # 7 tests on the real snapshot
```

Output is written to `output/lake/{bronze,silver,gold}/` as Parquet.

**Databricks:** `get_spark()` reuses the existing session. Run with `--format delta --output /Volumes/<catalog>/<schema>/tfl` as a scheduled Job.

## Taking it to production

- **Scheduling:** one API call only covers about 30 minutes ahead, so history comes from running the job every 1–5 minutes and appending to bronze (Databricks Jobs, Azure Data Factory or AWS Step Functions).
- **Incremental silver:** replace the window-based dedup with `MERGE INTO silver USING updates ON prediction_id`, so updated predictions overwrite old ones.
- **Table layout:** liquid clustering on `(day, stop_id)` for silver; predictive optimization takes care of `OPTIMIZE` and `VACUUM`.
- **Data quality:** the silver filters become Lakeflow Declarative Pipelines expectations, so bad rows are counted and alerted on instead of silently dropped.
- **Scale:** the code is parameterised by `line_id`. Covering all of London's bus network means looping over lines or calling `/Line/Mode/bus/Arrivals`.

## Project structure

```
├── src/tfl_pipeline/
│   ├── pipeline.py      # extract, bronze, silver, gold, write (all logic + reasoning in comments)
│   └── run.py           # CLI: python -m tfl_pipeline.run
├── notebooks/
│   └── tfl_medallion_pipeline.ipynb   # walkthrough with outputs
├── data/sample/         # a real TfL API response for offline runs and tests
├── tests/               # pytest suite
├── docs/                # chart used in this README
└── .github/workflows/   # CI: tests + end-to-end run on every push
```

## Tech

PySpark 3.5 · Medallion Architecture · Delta Lake-ready · pytest · GitHub Actions · TfL Unified API

---

**Semih Nebi Tokalak**, Data Engineer · [LinkedIn](https://www.linkedin.com/in/semihnebitokalak/) · [Website](https://semihnebitklk.github.io/)

Data: Powered by TfL Open Data. Contains OS data © Crown copyright and database rights 2016 and Geomni UK Map data © and database rights 2019.
