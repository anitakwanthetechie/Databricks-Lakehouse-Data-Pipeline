# Building an End-to-End Lakehouse Data Pipeline Using Databricks

An end-to-end data lakehouse pipeline built in Databricks that ingests Toronto Bike Share ridership data month by month, cleans and fixes it through a **bronze → silver → gold** medallion architecture, and serves the results to an interactive dashboard. The pipeline runs automatically when a new file lands, and it sends alerts if data quality drops.

Implemented as the final project for the *Big Data Management Systems and Tools* course at the University of Waterloo  (December 2026).

**Tech stack:** Databricks (Unity Catalog, Jobs, Alerts, Dashboards) **·** Apache Spark (PySpark, Spark SQL) **·** Delta Lake

---

## Highlights

- **Incremental loading.** Each run loads only new files. Re-running with no new data adds zero rows to every layer, and loading several months at once gives the same result as loading them one at a time.
- **Data cleaning and remediation.** Invalid trips are removed. This includes trips under 60 seconds, over 24 hours, missing an end station ID or end time. The source data also has an error where every trip's *end station name* is a copy of its *start station name*. The pipeline rebuilds the correct names from a station lookup table and fills in more of them as each new month is loaded.
- **Event-driven orchestration.** A Databricks job runs on a file-arrival trigger. An if/else task skips every step after ingestion when no new files have arrived.
- **Monitoring.** A SQL alert sends a notification email when more than 1% of the latest file's rows are dropped between bronze and silver. The automated job also sends an email for each pipeline run, notifiying of success or failure.
- **Reconciliation.** For every file, bronze rows = silver rows + dropped rows, so no data is lost or duplicated between layers.

---

## Architecture

```
  City of Toronto Open Data (monthly CSVs)
                │  manual upload
                ▼
  bike_raw.landing  (Unity Catalog volume)
                │  file-arrival trigger → bike_share_pipeline job
                │  (email notification on success/failure)
                ▼
  ┌──────────────────────────────────────────────────────────────┐
  │ BRONZE  bike_bronze.trips_raw                                │
  │           raw rows, all strings, plus ingestion metadata     │
  │         bike_ops.ingestion_log                               │
  │           one row per loaded file                            │
  ├──────────────────────────────────────────────────────────────┤
  │ SILVER  bike_silver.trips                                    │
  │           typed, cleaned, deduplicated,                      │
  │           end station names corrected                        │
  │         bike_silver.station_lookup                           │
  │           station_id → most recent station name              │
  ├──────────────────────────────────────────────────────────────┤
  │ GOLD    bike_gold.daily_ridership                            │ 
  │         bike_gold.station_hourly_demand                      │ 
  │         bike_gold.user_type_patterns                         │
  │         bike_gold.station_net_flow                           │
  └──────────────────────────────────────────────────────────────┘
                │
                ▼
  Toronto Bike Share dashboard (Ridership Insights + Pipeline Health)
  Alert: >1% row drop bronze → silver
```

All objects live in the `workspace` catalog under five schemas: `bike_raw`, `bike_ops`, `bike_bronze`, `bike_silver` and `bike_gold`.

**Entity Relationship Diagram (ERD):**

![Toronto Bike Share dashboard](docs/images/bike_share_lakehouse_erd.png)

---

## Repository Structure

```
.
├── notebooks/
│   ├── 00_setup.py                        # Create schemas, landing volume and ingestion log
│   ├── 01_bronze_trip_ingest.py           # Incremental raw ingestion to bronze
│   ├── 02_bronze_trip_quality_checks.sql  # Data quality scorecard
│   ├── 03_silver_trips.py                 # Clean, type, fix station names, MERGE to silver
│   ├── 04_gold.py                         # Build the four gold aggregate tables
│   ├── 05_evaluation.py                   # Row counts, Delta versions, missing-name checks
│   ├── 06_analytics.py                    # SQL queries behind the dashboard
│   └── 99_reset_dev.py                    # Drop all tables (development only)
├── docs/
│   └── Big Data Team 12 Project - Building an End-to-End Lakehouse Data Pipeline with Databricks.pdf
└── README.md
```

> The raw CSV files are not included in this repo. Download them from the [Bike Share Toronto Ridership Data](https://open.toronto.ca/dataset/bike-share-toronto-ridership-data) page on the City of Toronto Open Data Portal.

---

## AI/BI Dashboard in Databricks

![Toronto Bike Share dashboard](docs/images/Ridership.png)

---

## Author

**Anita Kwan**, University of Waterloo, Big Data Management Systems and Tools (Group 12)

For the full report, refer to [Big Data Team 12 Project - Building an End-to-End Lakehouse Data Pipeline with Databricks.pdf](docs/Big%20Data%20Team%2012%20Project%20-%20Building%20an%20End-to-End%20Lakehouse%20Data%20Pipeline%20with%20Databricks.pdf).

For the project open discussion, refer to [Project Open Discussion.pdf](docs/Big%20Data%20Team%2012%20Project%20-%20Building%20an%20End-to-End%20Lakehouse%20Data%20Pipeline%20with%20Databricks.pdf).
