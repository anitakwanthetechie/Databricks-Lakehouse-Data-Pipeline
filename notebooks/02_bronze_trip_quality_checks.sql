-- Databricks notebook source
-- MAGIC %md
-- MAGIC ## Step 02: Trip Data Quality Checks (Bronze)
-- MAGIC
-- MAGIC Evaluate the quality of the ridership data loaded to the bronze layer, so that we can remediate any inconsistencies in the silver layer.
-- MAGIC
-- MAGIC The data quality scorecard checks the following in `workspace.bike_bronze.trips_raw`
-- MAGIC
-- MAGIC a. Check for the total number of rows.  
-- MAGIC b. Number of unique trip ids in column `Trip_Id`.  
-- MAGIC c. Number of null values in columns `Trip_Id`, `Start_Station_Id`, `End_Station_Id`, and `Trip_Duration`.   
-- MAGIC d. Number of trips where `Trip_Duration` is under 60 seconds (dropped in silver).  
-- MAGIC e. Number of trips where `Trip_Duration` is over 24 hours or 86400 seconds (dropped in silver).  
-- MAGIC f. Number of trips whose end station name was copied from the start station name (we need to remediate this in silver). 
-- MAGIC
-- MAGIC Other "rules" to implement in silver layer:
-- MAGIC
-- MAGIC * Drop entries where `End_Station_Id` is null
-- MAGIC
-- MAGIC Certain special characters in the source csv files were not being interpreted correctly when loaded into the bronze layer. This suggests a potential character encoding compatibility issue.  We'll also perform checks on `Start_Station_Name` and `End_Station_Name` from `workspace.bike_bronze.trips_raw` to identify incorrectly rendered or unexpected characters. This will help ensure that the raw data is preserved accurately before proceeding with subsequent transformation stages.

-- COMMAND ----------

-- Data Quality Scorecard
SELECT
  COUNT(*)                                   AS total_rows,
  COUNT(DISTINCT Trip_Id)                    AS distinct_trip_ids,
  count_if(Trip_Id IS NULL)                  AS null_trip_id, 
  count_if(Start_Station_Id IS NULL)         AS null_start_station,
  count_if(End_Station_Id IS NULL)           AS null_end_station,
  count_if(try_cast(Trip_Duration AS INT) IS NULL)  AS unparseable_duration,
  count_if(try_cast(Trip_Duration AS INT) < 60)     AS under_60_sec,
  count_if(try_cast(Trip_Duration AS INT) > 86400)  AS over_24_hours,
  count_if(try_to_timestamp(End_Time) < try_to_timestamp(Start_Time)) AS end_before_start,
  count_if(Start_Station_Id <> End_Station_Id
           AND trim(Start_Station_Name) = trim(End_Station_Name))    AS end_name_copied
FROM workspace.bike_bronze.trips_raw

-- COMMAND ----------

-- Whenever End_Station_Id is null, the End_Station_Name is the same as Start_Station_Name
-- There is no way to deduce the End_Station_Id from the name, so we can't fix it
-- Drop these entries in silver layer.
SELECT * FROM workspace.bike_bronze.trips_raw
WHERE End_Station_Id IS NULL

-- COMMAND ----------

-- Get the number of trips with respect to user type and bike model
SELECT User_Type, Bike_Model, COUNT(*) AS trips
FROM workspace.bike_bronze.trips_raw
GROUP BY ALL
ORDER BY trips DESC

-- COMMAND ----------

-- Check whether stations are unique in the data (i.e. see if stations whose ID has more than one name)
SELECT Start_Station_Id, COUNT(DISTINCT trim(Start_Station_Name)) AS name_count,
       collect_set(trim(Start_Station_Name)) AS names
FROM workspace.bike_bronze.trips_raw
GROUP BY Start_Station_Id
HAVING name_count > 1

-- COMMAND ----------

-- Confirm there are not strange, unintelligible characters in Start_Station_Name
SELECT DISTINCT Start_Station_Name
FROM workspace.bike_bronze.trips_raw
WHERE Start_Station_Name LIKE '%–%' OR Start_Station_Name LIKE '%É%' OR Start_Station_Name LIKE '%�%';

-- COMMAND ----------

SELECT count_if(Start_Station_Name LIKE '%�%' OR End_Station_Name LIKE '%�%') AS bad_chars,
       count_if(Start_Station_Name LIKE '%–%' OR Start_Station_Name LIKE '%É%') AS accented_ok
FROM workspace.bike_bronze.trips_raw
WHERE _source_file_name = 'bikeshare_2025_03.csv';