# Databricks notebook source
# MAGIC %md
# MAGIC ## Step 05: Evaluate each load
# MAGIC
# MAGIC In this notebook, we perform the following:
# MAGIC
# MAGIC * Obtain current snapshot, namely the row counts of all tables from all 3 medallion layers and the delta version of each table.  **NOTE:**  Operations like WRITE, MERGE, DELETE, APPEND, ALTER or OPTIMIZE increase the version number.
# MAGIC * Get trip totals for each month from gold.
# MAGIC * The end stations that do not have a name specified yet, and the number of trips that ended there.
# MAGIC * The total number of end stations that are still missing their name and the total number of trips that ended at such a station.

# COMMAND ----------

# Current Snapshot
# NOTE: Delta version is table's current version number in Delta Lake
from pyspark.sql import functions as F

TABLES = ["bike_bronze.trips_raw", "bike_silver.trips", "bike_silver.station_lookup",
          "bike_gold.daily_ridership", "bike_gold.station_hourly_demand",
          "bike_gold.user_type_patterns", "bike_gold.station_net_flow"]

def snapshot():
    rows = []
    for t in TABLES:
        full = f"workspace.{t}"
        version = spark.sql(f"DESCRIBE HISTORY {full}").agg(F.max("version")).first()[0]
        rows.append((t, spark.table(full).count(), version))
    return spark.createDataFrame(rows, "table string, row_count long, delta_version long")

display(snapshot())

# COMMAND ----------

# MAGIC %sql
# MAGIC --Monthly Totals
# MAGIC SELECT date_format(trip_month, 'MMM yyyy') AS month, sum(trips) AS trips
# MAGIC FROM workspace.bike_gold.daily_ridership
# MAGIC GROUP BY trip_month
# MAGIC ORDER BY trip_month;

# COMMAND ----------

# MAGIC %sql
# MAGIC --Missing end station names
# MAGIC --Trips whose end station never appeared as a start station have no name yet. This should shrink as more months load.
# MAGIC SELECT end_station_id, count(*) AS trips
# MAGIC FROM workspace.bike_silver.trips
# MAGIC WHERE end_station_name IS NULL
# MAGIC GROUP BY 1
# MAGIC ORDER BY 1;

# COMMAND ----------

# MAGIC %sql
# MAGIC --Missing name summary
# MAGIC SELECT count(DISTINCT end_station_id) AS stations_without_name,
# MAGIC        count(*)                       AS trips_without_name
# MAGIC FROM workspace.bike_silver.trips
# MAGIC WHERE end_station_name IS NULL;