# Databricks notebook source
# MAGIC %md
# MAGIC ## Step 06: Analytics
# MAGIC
# MAGIC This notebook contains queries that analyze ridership number and trends.  These queries will be transferred over to the Databricks dashboard.  The queries are as follows:
# MAGIC
# MAGIC * Ridership data by month, including of casual and ebike riders.  Number of trips increased as weather progressively gets better.  Percentage of casual and ebike riders increase as well in the spring months.  
# MAGIC * Daily ridership numbers by day of the week.
# MAGIC * Hourly demand by weekday and weekend, in percentages.
# MAGIC * Members compared with casual riders.  For the `weekday_rush_pct` column, we consider only rush hours only (i.e. hours 7, 8, 9, 16, 17, 18).
# MAGIC * Top 10 stations with the most departures, and the percentage of casual riders at each station.
# MAGIC * Pipeline health analytics, number of rows loaded in bronze and in silver, and number of rows dropped in between (by file that was loaded).

# COMMAND ----------

# MAGIC %sql
# MAGIC --SQL Dataset in Dashboard: q1_monthly
# MAGIC --How did ridership change month to month? 
# MAGIC --This query divides by days in the month, so a short February doesn't look artificially low.
# MAGIC SELECT date_format(trip_month, 'MMM yyyy')                       AS month,
# MAGIC        sum(trips)                                                AS trips,
# MAGIC        count(DISTINCT trip_date)                                 AS days,
# MAGIC        round(sum(trips) / count(DISTINCT trip_date))             AS trips_per_day,
# MAGIC        round(100 * sum(CASE WHEN user_type = 'Casual'   THEN trips END) / sum(trips), 1) AS casual_pct,
# MAGIC        round(100 * sum(CASE WHEN bike_type = 'Electric' THEN trips END) / sum(trips), 1) AS ebike_pct
# MAGIC FROM workspace.bike_gold.daily_ridership
# MAGIC GROUP BY trip_month
# MAGIC ORDER BY trip_month; -- remove in dashboard

# COMMAND ----------

# MAGIC %sql
# MAGIC --SQL Dataset in Dashboard: q2_daily
# MAGIC --What did daily ridership look like?
# MAGIC SELECT trip_date, day_of_week, is_weekend, sum(trips) AS trips
# MAGIC FROM workspace.bike_gold.daily_ridership
# MAGIC GROUP BY ALL
# MAGIC ORDER BY trip_date; -- remove in dashboard

# COMMAND ----------

# MAGIC %sql
# MAGIC --SQL Dataset in Dashboard: q3_hourly
# MAGIC --Hourly demand by weekday and weekend
# MAGIC SELECT start_hour,
# MAGIC        round(100 * sum(CASE WHEN day_num BETWEEN 2 AND 6 THEN trips END)
# MAGIC                  / sum(sum(CASE WHEN day_num BETWEEN 2 AND 6 THEN trips END)) OVER (), 1) AS weekday_pct,
# MAGIC        round(100 * sum(CASE WHEN day_num IN (1, 7) THEN trips END)
# MAGIC                  / sum(sum(CASE WHEN day_num IN (1, 7) THEN trips END)) OVER (), 1)       AS weekend_pct
# MAGIC FROM workspace.bike_gold.user_type_patterns
# MAGIC GROUP BY start_hour
# MAGIC ORDER BY start_hour; -- remove in dashboard

# COMMAND ----------

# MAGIC %sql
# MAGIC --SQL Dataset in Dashboard: q4_riders
# MAGIC --Members compared with casual riders
# MAGIC SELECT user_type,
# MAGIC        sum(trips)                                            AS trips,
# MAGIC        round(sum(total_duration_min) / sum(trips), 1)        AS avg_trip_min,
# MAGIC        round(100 * sum(CASE WHEN day_num IN (1, 7) THEN trips END) / sum(trips), 1) AS weekend_pct,
# MAGIC        round(100 * sum(CASE WHEN day_num BETWEEN 2 AND 6
# MAGIC                              AND start_hour IN (7, 8, 9, 16, 17, 18) THEN trips END) / sum(trips), 1) AS weekday_rush_pct,
# MAGIC        round(100 * sum(CASE WHEN bike_type = 'Electric' THEN trips END) / sum(trips), 1) AS ebike_pct
# MAGIC FROM workspace.bike_gold.user_type_patterns
# MAGIC GROUP BY user_type;

# COMMAND ----------

# MAGIC %sql
# MAGIC --SQL Dataset in Dashboard: q5_stations
# MAGIC --Which stations are the busiest?
# MAGIC --per_day = total departures / number of days of data loaded
# MAGIC SELECT d.start_station_id                                    AS station_id,
# MAGIC        coalesce(l.station_name, 'Unknown')                   AS station,
# MAGIC        sum(d.departures)                                     AS departures,
# MAGIC        round(sum(d.departures) /
# MAGIC              (SELECT count(DISTINCT trip_date) FROM workspace.bike_gold.daily_ridership), 1) AS per_day,
# MAGIC        round(100 * sum(CASE WHEN d.user_type = 'Casual' THEN d.departures END) / sum(d.departures), 1) AS casual_pct
# MAGIC FROM workspace.bike_gold.station_hourly_demand d
# MAGIC LEFT JOIN workspace.bike_silver.station_lookup l
# MAGIC   ON d.start_station_id = l.station_id
# MAGIC GROUP BY ALL
# MAGIC ORDER BY departures DESC -- remove in dashboard
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %sql
# MAGIC --SQL Dataset in Dashboard: pipeline_health
# MAGIC -- Rows loaded in bronze and in silver, number of rows dropped in between (by file that was loaded)
# MAGIC SELECT l.name AS file, l.row_count AS bronze_rows, s.silver_rows,
# MAGIC        l.row_count - s.silver_rows AS dropped, l.load_timestamp, l.status
# MAGIC FROM workspace.bike_ops.ingestion_log l
# MAGIC LEFT JOIN (SELECT _source_file_name, count(*) AS silver_rows
# MAGIC            FROM workspace.bike_silver.trips GROUP BY 1) s
# MAGIC   ON l.name = s._source_file_name
# MAGIC ORDER BY l.load_timestamp;