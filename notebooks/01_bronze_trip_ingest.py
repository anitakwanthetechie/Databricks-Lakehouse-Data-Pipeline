# Databricks notebook source
# MAGIC %md
# MAGIC ## Step 01: Ingestion of Trip Data (Bronze)
# MAGIC
# MAGIC Compare what's in the landing folder against the ingestion log and process only files that haven't been loaded successfully. Data is not modified at this level.  We are also adding the following ingestion metadata to the bronze layer table, `bike_bronze.trips_raw`:
# MAGIC
# MAGIC * _batch_id
# MAGIC * _source_file_path
# MAGIC * _source_file_name
# MAGIC * _source_file_size
# MAGIC * _source_file_modified_at
# MAGIC * _load_timestamp
# MAGIC
# MAGIC **NOTE:** We'll use Coordinated Universal Time (UTC) for all metadata timestamps in the ingestion log and bronze layer.  Rationale for this is that UTC provides a single, unchanging reference point that eliminates time zone ambiguity, prevents Daylight Saving Time errors, and simplifies cross-system data processing.
# MAGIC
# MAGIC An exception to this is that all ridership fields are read in and loaded as strings.  Therefore, timestamp fields `Start_Time` and `End_Time` are strings displayed in the format they are represented in the csv file.

# COMMAND ----------

# Define Settings
from pyspark.sql import functions as F
from datetime import datetime, timezone
import uuid

CATALOG      = "workspace"
LANDING_PATH = f"/Volumes/{CATALOG}/bike_raw/landing/ridership"
T_INGEST_LOG = f"{CATALOG}.bike_ops.ingestion_log"
T_TRIPS_RAW     = f"{CATALOG}.bike_bronze.trips_raw"

# BATCH_ID is unique per run (a UTC timestamp plus a short random suffix)
BATCH_ID = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S") + "_" + uuid.uuid4().hex[:6]
print(BATCH_ID)

# COMMAND ----------

# Browse the files in the landing path
files = [(f.path, f.name, f.size,
          # Converts a file's modification time from millisecond-based Unix time into a datetime object in UTC
          datetime.fromtimestamp(f.modificationTime / 1000, tz=timezone.utc))
         for f in dbutils.fs.ls(LANDING_PATH)
         if f.name.lower().endswith(".csv")] # Include CSV files only (expand if necessary)

landing_df = spark.createDataFrame(files,
    "source string, name string, size_in_bytes long, last_modified timestamp")
    
display(landing_df)

# COMMAND ----------

# Keep only files not yet in the log

# Obtain successfully loaded entries from ingestion log
done_df = spark.table(T_INGEST_LOG).where("status = 'SUCCESS'")

# Identifies which incoming files are completely new
# An anti-join keeps rows from the left table (landing_df) only if they do not find a match in the right table (done_df)
new_files_df = landing_df.join(
    done_df, on=["source", "size_in_bytes", "last_modified"], how="left_anti")

new_files = new_files_df.collect() # Pulls every row into a Python list of PySpark Row objects
print(f"{len(new_files)} new file(s)")
for f in new_files:
    print("  ", f.name)

# COMMAND ----------

# Define a function to read raw data
def read_raw(f):
    df = (spark.read.format("csv")
          .option("header", "true")
          .option("inferSchema", "false")
          .option("encoding", "windows-1252")   # source files are not UTF-8
          .load(f.source))
    return (df
        .withColumn("_batch_id", F.lit(BATCH_ID))
        .withColumn("_source_file_path", F.lit(f.source))
        .withColumn("_source_file_name", F.lit(f.name))
        .withColumn("_source_file_size", F.lit(f.size_in_bytes).cast("bigint"))
        .withColumn("_source_file_modified_at", F.lit(f.last_modified))
        .withColumn("_load_timestamp", F.current_timestamp()))

# COMMAND ----------

# Load each new file to bronze layer, then record it in the ingestion log.  All files in this run share the same BATCH_ID.
for f in new_files:

    # Read the CSV as-is (all columns as strings) and add ingestion metadata
    df = read_raw(f)

    # Safe re-run: clear any rows from an earlier, interrupted load of this file.
    # Also handles a corrected file re-uploaded under the same name (old rows are replaced).
    # Skipped on the very first run, when the table doesn't exist yet.
    if spark.catalog.tableExists(T_TRIPS_RAW):
        spark.sql(f"DELETE FROM {T_TRIPS_RAW} WHERE _source_file_path = '{f.source}'")

    # saveAsTable creates the table on the first run
    df.write.format("delta").mode("append").saveAsTable(T_TRIPS_RAW)

    # Count rows from the table (not the DataFrame) to confirm what actually landed
    row_count = spark.table(T_TRIPS_RAW).where(F.col("_source_file_path") == f.source).count()

    # Build one log row; order must match the ingestion_log columns
    log_row = [(BATCH_ID, f.source, f.name, f.size_in_bytes,
                f.last_modified, row_count, datetime.now(timezone.utc), "SUCCESS")]

    # Use the log table's own schema so types match exactly, then append.
    # Logging happens only after a successful write, so a failed load is retried next run.
    (spark.createDataFrame(log_row, spark.table(T_INGEST_LOG).schema)
          .write.mode("append").saveAsTable(T_INGEST_LOG))

    print(f"{f.name}: {row_count:,} rows loaded")

# COMMAND ----------

# Report the new-file count to the job
# Pass the number of new files to later tasks in the job (ignored when run interactively)
dbutils.jobs.taskValues.set(key="new_files", value=len(new_files))

# COMMAND ----------

# MAGIC %sql
# MAGIC --Validate the load
# MAGIC SELECT _source_file_name, COUNT(*) AS rows FROM workspace.bike_bronze.trips_raw GROUP BY 1;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM workspace.bike_ops.ingestion_log;