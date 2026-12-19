# Databricks notebook source
# MAGIC %md
# MAGIC ## Step 04: Build the aggregate tables (Gold)
# MAGIC
# MAGIC Feature engineering and aggregations are performed at the gold level.  BI tools would normally connect to the data at this level.  Gold-level tables are usually much smaller, making dashboards and queries that connect to them run much faster.
# MAGIC
# MAGIC Feature Engineering: 
# MAGIC
# MAGIC * trip_month - Represented as yyyy-MM-01 (e.g. March 31, 2025 would be displayed as 2025-03-01)
# MAGIC * trip_date - Defined as the date of `start_time`
# MAGIC * day_num - 1 = Sun, 2 = Mon, 3 = Tue, 4 = Wed, 5 = Thu, 6 = Fri, 7 = Sat
# MAGIC * day_of_week  - Sun, Mon, Tue, Wed, Thu, Fri, Sat 
# MAGIC * is_weekend - true (Sat and Sun)/false (all weekdays)
# MAGIC * start_hour - 0 to 23
# MAGIC * duration_min  - Trip duration in minutes (i.e `trip_duration_sec`/60)
# MAGIC * bike_type - Electric (if `bike_model` is EFIT, EFIT G5) or Classic (if `bike_model` is ICONIC)
# MAGIC
# MAGIC Aggregate Tables:
# MAGIC
# MAGIC * workspace.bike_gold.daily_ridership - Contains daily ridership data.  Exactly one row exists for each unique combination `trip_month` + `trip_date` + `day_of_week` + `is_weekend`+ `user_type` + `bike_type`. 
# MAGIC * workspace.bike_gold.station_hourly_demand - Departures by station and hour.  Exactly one row exists for each unique combination`trip_month` + `trip_date` + `day_of_week` + `is_weekend` + `start_hour` + `start_station_id` + `user_type` + `bike_type`.
# MAGIC * workspace.bike_gold.user_type_patterns - Member vs casual patterns.  Exactly one row exists for each unique combination `trip_month` + `user_type` +  `bike_type` + `day_num` + `day_of_week`+ `start_hour`. 
# MAGIC * workspace.bike_gold.station_net_flow - Station net flow (i.e. net_flow = arrivals - departures; negative means bikes are draining out of the station).  Exactly one row exists for each unique combination of `trip_month` + `station_id` + `day_num` + `day_of_week` + `hour`.
# MAGIC * All gold-level aggregate tables include the metadata column `_gold_loaded_at` timestamp, which records when each row was written.
# MAGIC
# MAGIC **NOTE:** Date and hour columns are calculated in Toronto time and stored as plain values.  Gold tables store no trip timestamps.

# COMMAND ----------

# Configure settings
from pyspark.sql import functions as F

spark.conf.set("spark.sql.session.timeZone", "America/Toronto")   # hours and dates in Toronto time

CATALOG = "workspace"
T_TRIPS = f"{CATALOG}.bike_silver.trips"
GOLD    = f"{CATALOG}.bike_gold"

# COMMAND ----------

# Obtain data from silver layer and add a few feature-engineered columns
trips = spark.table(T_TRIPS).withColumns({
    "trip_month":   F.trunc(F.to_date("start_time"), "month"),   # e.g. 2025-01-01
    "trip_date":    F.to_date("start_time"),
    "day_num":      F.dayofweek("start_time"),                   # 1 = Sun ... 7 = Sat (for sorting)
    "day_of_week":  F.date_format("start_time", "E"),            # Sun, Mon, ...
    "is_weekend":   F.dayofweek("start_time").isin(1, 7),
    "start_hour":   F.hour("start_time"),
    "duration_min": F.col("trip_duration_sec") / 60,
    "bike_type":    F.when(F.col("bike_model").isin("EFIT", "EFIT G5"), "Electric")
                     .when(F.col("bike_model") == "ICONIC", "Classic")
                     .otherwise("Unknown")
})
display(trips)

# COMMAND ----------

# Helper functions used for incremental refresh

# Months that have Silver rows loaded since this Gold table was last refreshed
def months_to_refresh(gold_table):

    # Start with all rows from silver
    df = trips

    # If the table exists, find when it was last written
    if spark.catalog.tableExists(gold_table):

        # read gold table, get latest load timestamp, then pull that single value out of the one-row result into var last 
        last = spark.table(gold_table).agg(F.max("_gold_loaded_at")).first()[0]   

        # Keeps only the silver rows loaded after the timestamp (i.e. trips gold hasn't seen yet. 
        # F.lit(last) turns the Python value into something Spark can compare against a column.
        df = df.where(F.col("_silver_loaded_at") > F.lit(last))

    # Returns the unique months among those new rows as a list of rows
    return [r.trip_month for r in df.select("trip_month").distinct().collect()]

# Rebuild only the changed months of a Gold table
def write_gold(agg_df, gold_table):

    # Get list of changed months
    months = months_to_refresh(gold_table)

    # If the list is empty, prints a message and exits early
    if not months:
        print(f"{gold_table}: up to date, skipped")
        return
    
    # Builds a SQL condition as a text string:
    # e.g. trip_month IN ('2025-04-01')", or "trip_month IN ('2025-01-01', '2025-02-01', '2025-03-01')" 
    cond = "trip_month IN (" + ", ".join(f"'{m}'" for m in months) + ")"

    # Filters the aggregation to keep only the changed months 
    # Include current timestamps for each row loaded into gold table
    out = agg_df.where(cond).withColumn("_gold_loaded_at", F.current_timestamp())

    # Prepares a writer that will save in Delta format
    writer = out.write.format("delta")
    
    # If the table exists, set the writer to overwrite only the rows matching the SQL condition
    if spark.catalog.tableExists(gold_table):
        writer = writer.mode("overwrite").option("replaceWhere", cond)   
    
    # Write the data, and it's the moment Spark runs the aggregation. On the first run, the table is created; on later runs, it replaces only the matching months.
    writer.saveAsTable(gold_table)                                      

    # Prints which months were rewritten, e.g. refreshed ['2025-04-01']
    print(f"{gold_table}: refreshed {[str(m) for m in months]}")

# COMMAND ----------

# Daily ridership data, shows trends over time (workspace.bike_gold.daily_ridership table)
daily_ridership = (trips
    .groupBy("trip_month", "trip_date", "day_of_week", "is_weekend", "user_type", "bike_type")
    .agg(F.count("*").alias("trips"),
         F.round(F.sum("duration_min"), 1).alias("total_duration_min"),
         F.round(F.avg("duration_min"), 1).alias("avg_duration_min")))

write_gold(daily_ridership, f"{GOLD}.daily_ridership")

display(spark.table(f"{GOLD}.daily_ridership"))

# COMMAND ----------

# Departures by station and hour (workspace.bike_gold.station_hourly_demand)
station_hourly_demand = (trips
    .groupBy("trip_month", "trip_date", "day_of_week", "is_weekend",
             "start_hour", "start_station_id", "user_type", "bike_type")
    .agg(F.count("*").alias("departures")))

write_gold(station_hourly_demand, f"{GOLD}.station_hourly_demand")

display(spark.table(f"{GOLD}.station_hourly_demand"))

# COMMAND ----------

# Member vs casual patterns (workspace.bike_gold.user_type_patterns)
user_type_patterns = (trips
    .groupBy("trip_month", "user_type", "bike_type", "day_num", "day_of_week", "start_hour")
    .agg(F.count("*").alias("trips"),
         F.round(F.sum("duration_min"), 1).alias("total_duration_min"),
         F.round(F.avg("duration_min"), 1).alias("avg_duration_min")))

write_gold(user_type_patterns, f"{GOLD}.user_type_patterns")

display(spark.table(f"{GOLD}.user_type_patterns"))

# COMMAND ----------

# Station net flow (net_flow = arrivals - departures; negative means bikes are draining out of the station
# (workspace.bike_gold.station_net_flow table)
departures = trips.select(
    "trip_month", F.col("start_station_id").alias("station_id"),
    "day_num", "day_of_week", F.col("start_hour").alias("hour"),
    F.lit(1).alias("departures"), F.lit(0).alias("arrivals"))

arrivals = trips.select(
    "trip_month", F.col("end_station_id").alias("station_id"),
    F.dayofweek("end_time").alias("day_num"), F.date_format("end_time", "E").alias("day_of_week"),
    F.hour("end_time").alias("hour"),
    F.lit(0).alias("departures"), F.lit(1).alias("arrivals"))

station_net_flow = (departures.unionByName(arrivals)
    .groupBy("trip_month", "station_id", "day_num", "day_of_week", "hour")
    .agg(F.sum("departures").alias("departures"), F.sum("arrivals").alias("arrivals"))
    .withColumn("net_flow", F.col("arrivals") - F.col("departures")))

write_gold(station_net_flow, f"{GOLD}.station_net_flow")

display(spark.table(f"{GOLD}.station_net_flow"))

# COMMAND ----------

# MAGIC %sql
# MAGIC --Checks
# MAGIC SELECT 'daily_ridership' AS tbl, count(*) AS rows, sum(trips) AS total FROM workspace.bike_gold.daily_ridership
# MAGIC UNION ALL SELECT 'station_hourly_demand', count(*), sum(departures) FROM workspace.bike_gold.station_hourly_demand
# MAGIC UNION ALL SELECT 'user_type_patterns', count(*), sum(trips) FROM workspace.bike_gold.user_type_patterns
# MAGIC UNION ALL SELECT 'station_net_flow', count(*), sum(net_flow) FROM workspace.bike_gold.station_net_flow;