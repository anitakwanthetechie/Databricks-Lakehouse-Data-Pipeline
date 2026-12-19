# Databricks notebook source
# MAGIC %md
# MAGIC ## Step 00: Setup
# MAGIC
# MAGIC In this notebook, we create the following schemas under the workspace catalog.
# MAGIC
# MAGIC * `bike_raw` - A volume will be created.  This will be the landing path for the monthly bikeshare ridership csv files, which can be found here: https://open.toronto.ca/dataset/bike-share-toronto-ridership-data/.  We will be working strictly with the 2025 files. Note that these files will be manually uploaded to the landing path.
# MAGIC * `bike_bronze` - The raw data from the csv files will be uploaded here.  No modifications will be made to the data.
# MAGIC * `bike_silver` - Raw data from the bronze layer will be cleaned, and missing data will be addressed.  Invalid trips that will not add any value to the analytics portion of the project will also be removed.
# MAGIC * `bike_gold` - Feature engineering and data aggregation will be performed.  The intent is reduce the number of rows of data here, so that BI tools or dashboards that connect to this layer can run much faster.
# MAGIC * `bike_ops` - The ingestion log table will be created here.  The log will keep track of the files loaded to the bronze layer in each batch, when it was loaded, file size, number of rows in the data, and the status of the load (i.e. SUCCESS/FAILURE).  It is used for auditing purposes.

# COMMAND ----------

# Configure settings
CATALOG = "workspace"
SCHEMAS = ["bike_raw", "bike_bronze", "bike_silver", "bike_gold", "bike_ops"]
LANDING_PATH = f"/Volumes/{CATALOG}/bike_raw/landing/ridership"
T_INGEST_LOG = "workspace.bike_ops.ingestion_log"

# COMMAND ----------

# Create schemas and volumes
for s in SCHEMAS:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{s}")

spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.bike_raw.landing") 
dbutils.fs.mkdirs(LANDING_PATH) # Use file system utilities to create the landing directory

# COMMAND ----------

# Confirm there is a file.  Use file system utilities to list the files in the landing directory
display(dbutils.fs.ls(LANDING_PATH))

# COMMAND ----------

# Take a peek at the raw content in the csv file.
first_file = dbutils.fs.ls(LANDING_PATH)[0].path # Find and save the file path of first item inside landing directory
print(dbutils.fs.head(first_file, 1000))

# COMMAND ----------

# MAGIC %sql
# MAGIC --Create a log table to track ingested data
# MAGIC CREATE TABLE IF NOT EXISTS workspace.bike_ops.ingestion_log (
# MAGIC   batch_id        STRING,     -- Groups all sources loaded in the same run
# MAGIC   source          STRING,     -- File path 
# MAGIC   name            STRING,     -- File name
# MAGIC   size_in_bytes   BIGINT,     -- File size
# MAGIC   last_modified   TIMESTAMP,  -- File modified time
# MAGIC   row_count       BIGINT,     -- Rows written to Bronze; should match the source
# MAGIC   load_timestamp  TIMESTAMP,  -- When the pipeline loaded it
# MAGIC   status          STRING      -- SUCCESS / FAILED
# MAGIC )
# MAGIC COMMENT 'One row per source processed by the Bronze layer.
# MAGIC A source is skipped if a SUCCESS row exists with the same source, size and last_modified.'

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE TABLE workspace.bike_ops.ingestion_log

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE TABLE EXTENDED workspace.bike_ops.ingestion_log

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE DETAIL workspace.bike_ops.ingestion_log;

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY workspace.bike_ops.ingestion_log;