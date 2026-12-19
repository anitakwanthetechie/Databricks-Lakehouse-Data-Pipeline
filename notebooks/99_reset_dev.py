# Databricks notebook source
# MAGIC %md
# MAGIC ## Step 99: Reset the Development Environment
# MAGIC
# MAGIC The code in this notebook is used to reset the development environment during the coding and testing phases of the project.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Bronze Complete Reset
# MAGIC DROP TABLE IF EXISTS workspace.bike_ops.ingestion_log;
# MAGIC DROP TABLE IF EXISTS workspace.bike_bronze.trips_raw;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Silver Complete Reset
# MAGIC DROP TABLE IF EXISTS workspace.bike_silver.trips;
# MAGIC DROP TABLE IF EXISTS workspace.bike_silver.station_lookup;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Gold Complete Reset
# MAGIC DROP TABLE IF EXISTS workspace.bike_gold.daily_ridership;
# MAGIC DROP TABLE IF EXISTS workspace.bike_gold.station_hourly_demand;
# MAGIC DROP TABLE IF EXISTS workspace.bike_gold.user_type_patterns;
# MAGIC DROP TABLE IF EXISTS workspace.bike_gold.station_net_flow;