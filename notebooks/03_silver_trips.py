# Databricks notebook source
# MAGIC %md
# MAGIC ## Step 03: Build the trips table (Silver)
# MAGIC
# MAGIC In the silver layer, we'll perform the following:
# MAGIC
# MAGIC a. Standardize column names to lowercase snake_case.  
# MAGIC b. Assign data types to columns in the ridership data.  The following fields are defined as not null: `trip_id`, `trip_duration_sec`, `start_time`, `end_time`, `start_station_id`, `end_station_id`.  
# MAGIC c. Drop trips with no `end_station_id`.   
# MAGIC d. Drop trips with `trip_duration_sec` under 60 seconds.  
# MAGIC e. Drop trips with `trip_duration_sec` over 24 hours. 
# MAGIC f. Load the cleaned and remediated data into `workspace.bike_silver.trips`.  
# MAGIC g. Include the following metadata columns in `workspace.bike_silver.trips`: `_batch_id`, `_source_file_name`, `_silver_loaded_at`.   
# MAGIC h. Create a lookup table called `workspace.bike_silver.station_lookup` with `start_station_id` and `start_station_name`.  This table is rebuilt every time a new file is loaded.  Using this info, correct the `end_station_name`.  Recall that upon inspecting the data, we noticed that when the raw data was originally prepared by the author, end station names were merely copied over as is from its respective `start_station_name` column , even when the start and end station id's were different.  Also, every time a new file is loaded, there is logic in this notebook that checks `workspace.bike_silver.trips` to determine if the latest rebuilt lookup table has a corresponding station id and name pair for entries that were loaded earlier and have missing `end_station_name`.  
# MAGIC i. Timestamps are now displayed in Toronto time.

# COMMAND ----------

# Define Settings
from pyspark.sql import functions as F

spark.conf.set("spark.sql.session.timeZone", "America/Toronto") # Display timestamps in Toronto Time

CATALOG     = "workspace"
T_TRIPS_RAW = f"{CATALOG}.bike_bronze.trips_raw"
T_TRIPS     = f"{CATALOG}.bike_silver.trips"
T_LOOKUP    = f"{CATALOG}.bike_silver.station_lookup"

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Create the silver table
# MAGIC CREATE TABLE IF NOT EXISTS workspace.bike_silver.trips (
# MAGIC   trip_id            BIGINT NOT NULL,
# MAGIC   trip_duration_sec  INT NOT NULL,
# MAGIC   start_time         TIMESTAMP NOT NULL,
# MAGIC   end_time           TIMESTAMP NOT NULL,
# MAGIC   start_station_id   INT NOT NULL,
# MAGIC   start_station_name STRING,
# MAGIC   end_station_id     INT NOT NULL,
# MAGIC   end_station_name   STRING,
# MAGIC   bike_id            INT,
# MAGIC   bike_model         STRING,
# MAGIC   user_type          STRING,
# MAGIC   _batch_id          STRING,
# MAGIC   _source_file_name  STRING,
# MAGIC   _silver_loaded_at  TIMESTAMP
# MAGIC )
# MAGIC COMMENT 'Cleaned trips, one row per trip_id. Trips with no end station, under 60s or over 24 h are removed.';

# COMMAND ----------

# Use only the new bronze batches
done_batches = spark.table(T_TRIPS).select("_batch_id").distinct()
new_bronze   = spark.table(T_TRIPS_RAW).join(done_batches, "_batch_id", "left_anti")
print(f"{new_bronze.count():,} new Bronze rows")


# COMMAND ----------

# Standardize column names
# Store timestamps as UTC but show them in Toronto time
typed = new_bronze.selectExpr(
    "try_cast(Trip_Id AS BIGINT)            AS trip_id",
    "try_cast(Trip_Duration AS INT)         AS trip_duration_sec",
    "try_to_timestamp(Start_Time)           AS start_time",
    "try_to_timestamp(End_Time)             AS end_time",
    "try_cast(Start_Station_Id AS INT)      AS start_station_id",
    "trim(Start_Station_Name)               AS start_station_name",
    "try_cast(End_Station_Id AS INT)        AS end_station_id",
    "try_cast(Bike_Id AS INT)               AS bike_id",
    "upper(trim(Bike_Model))                AS bike_model",
    "initcap(trim(User_Type))               AS user_type",
    "_batch_id", "_source_file_name"
)

# Count the rows each rule will remove (keep these numbers for the report)
display(typed.selectExpr(
    "count(*)                                AS rows_in",
    "count_if(end_station_id IS NULL)        AS no_end_station",
    "count_if(trip_duration_sec < 60)        AS under_60_sec",
    "count_if(trip_duration_sec > 86400)     AS over_24_hours",
    "count_if(end_time IS NULL)              AS no_end_time"))

# COMMAND ----------

# When there is no end_time, trip_duration_sec is 0
display(typed.filter("end_time IS NULL"))

# COMMAND ----------

# Drop invalid trips and remove duplicates
clean = typed.where("""
    end_station_id IS NOT NULL
    AND trip_duration_sec >= 60
    AND trip_duration_sec <= 86400
    AND trip_id IS NOT NULL AND start_time IS NOT NULL
    AND end_time IS NOT NULL AND start_station_id IS NOT NULL
""")

deduped = clean.dropDuplicates(["trip_id"])

print(f"After rules c-e:    {clean.count():,}")
print(f"Duplicates removed: {clean.count() - deduped.count():,}")

# COMMAND ----------

# MAGIC %sql
# MAGIC --Create/replace the station lookup table (i.e. the lookup table is rebuilt every time a file is loaded)
# MAGIC CREATE OR REPLACE TABLE workspace.bike_silver.station_lookup AS
# MAGIC SELECT try_cast(Start_Station_Id AS INT)                               AS station_id,
# MAGIC        max_by(trim(Start_Station_Name), try_to_timestamp(Start_Time))  AS station_name -- most recent name wrt timestamp 
# MAGIC FROM workspace.bike_bronze.trips_raw
# MAGIC GROUP BY 1;
# MAGIC
# MAGIC SELECT count(*) AS stations FROM workspace.bike_silver.station_lookup;

# COMMAND ----------

# Correct the End_Station_Name
end_lookup = (spark.table(T_LOOKUP)
              .withColumnRenamed("station_id", "end_station_id")
              .withColumnRenamed("station_name", "end_station_name"))

# If matching end_station_id is not found in end_lookup, end_station_name is set to NULL
silver_df = (deduped.join(end_lookup, "end_station_id", "left")
                    .withColumn("_silver_loaded_at", F.current_timestamp()))

display(silver_df.selectExpr(
    "count(*) AS rows",
    "count_if(end_station_name IS NULL) AS missing_end_name",
    "count_if(start_station_id <> end_station_id AND start_station_name = end_station_name) AS still_copied"))

silver_df.createOrReplaceTempView("silver_updates")   # lets the SQL MERGE below read it

# COMMAND ----------

# MAGIC %sql
# MAGIC --MERGE into Silver
# MAGIC MERGE INTO workspace.bike_silver.trips AS t
# MAGIC USING silver_updates AS s
# MAGIC ON t.trip_id = s.trip_id            --if there is match, then update; otherwise insert new entry
# MAGIC WHEN MATCHED THEN UPDATE SET *
# MAGIC WHEN NOT MATCHED THEN INSERT *;

# COMMAND ----------

# MAGIC %sql
# MAGIC --Fill in missing end station names that are defined in later loads (i.e. recheck entire silver table and fill in 
# MAGIC --silver entries with null end_station_name if it is defined in the most recently built lookup table)
# MAGIC MERGE INTO workspace.bike_silver.trips AS t
# MAGIC USING workspace.bike_silver.station_lookup AS l
# MAGIC ON  t.end_station_id = l.station_id
# MAGIC AND t.end_station_name IS NULL
# MAGIC WHEN MATCHED THEN UPDATE SET t.end_station_name = l.station_name;

# COMMAND ----------

# MAGIC %sql
# MAGIC --Check Bronze against Silver for each file
# MAGIC SELECT b._source_file_name,
# MAGIC        b.bronze_rows,
# MAGIC        s.silver_rows,
# MAGIC        b.bronze_rows - s.silver_rows AS dropped
# MAGIC FROM (SELECT _source_file_name, count(*) AS bronze_rows
# MAGIC       FROM workspace.bike_bronze.trips_raw GROUP BY 1) b
# MAGIC LEFT JOIN (SELECT _source_file_name, count(*) AS silver_rows
# MAGIC            FROM workspace.bike_silver.trips GROUP BY 1) s
# MAGIC   USING (_source_file_name);

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT min(start_time) AS first_trip, max(start_time) AS last_trip
# MAGIC FROM workspace.bike_silver.trips;

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE TABLE workspace.bike_silver.trips