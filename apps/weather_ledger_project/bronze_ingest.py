import csv
import os
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType
from pyspark.sql.functions import col, to_timestamp

NAMESPACE = "local.weather"
TABLE_NAME = f"{NAMESPACE}.bronze_events"


DATA_DIR= "/opt/spark-data/weather_ledger_project/landing"
baseline_file = os.path.join(DATA_DIR, "weather_baseline.csv")
changes_file = os.path.join(DATA_DIR, "weather_changes.csv")

def get_source_batch_id(path):
   if not os.path.isfile(path):
       raise FileNotFoundError(f"File not found: {path}")
   
   with open(path, 'r', newline='', encoding='utf-8') as file:
       reader = csv.DictReader(file)
       first_row = next(reader, None)
       if first_row is None:
           raise ValueError(f"No data found in file: {path}")
       
       batch_id = first_row.get('source_batch_id')
       if batch_id is None:
           raise ValueError(f"'source_batch_id' column is missing in file: {path}")
       
   return batch_id

#discover the batch_id from the actual source file
base_line_batch_id = get_source_batch_id(baseline_file)
changes_batch_id = get_source_batch_id(changes_file)

spark = SparkSession.builder \
    .appName("weather-BronzeIngest_Event") \
        .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

spark.sql(f"create namespace if not exists {NAMESPACE}")
loaded = set()

if spark.catalog.tableExists(TABLE_NAME):
    loaded = {
        row.source_batch_id for row in (spark.table(TABLE_NAME)
        .select("source_batch_id")
        .distinct()
        .collect()
        )
    }

#load the baseline and then changes batch
if base_line_batch_id not in loaded:
    path = baseline_file
elif changes_batch_id not in loaded:
    path = changes_file
else:
    print("All batches have been loaded. No new data to ingest.")
    spark.stop()
    raise SystemExit("Exiting the ingestion process.")

#read the data into spark DataFrame
events = (spark.read.format("csv")
         .option("header", "true")
         .option("inferSchema", "true")
         .csv(path)
         .withColumns({
             "observed_at": to_timestamp(col("observed_at"), "yyyy-MM-dd HH:mm:ss"),
             "ingested_at": to_timestamp(col("ingested_at"), "yyyy-MM-dd HH:mm:ss"),
         })
)

batch_id = events.select("source_batch_id").first()[0]

#create table on the first load
if not spark.catalog.tableExists(TABLE_NAME):
    events.writeTo(TABLE_NAME).using("iceberg").create()
else:
    events.writeTo(TABLE_NAME).using("iceberg").append()

print(f"Loaded batch_id:{batch_id} : events count: {events.count()} into table: {TABLE_NAME}")
print(f"Bronze total count: {spark.table(TABLE_NAME).count()}")

spark.stop()
