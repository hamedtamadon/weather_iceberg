import csv
import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, count, col, max, min, stddev, sum, to_date

SILVER_TABLE = "local.weather.silver_events"
GOLD_TABLE = "local.weather.gold_daily_summary"
OUTPUT = "/opt/spark-data/weather_ledger_project/power_bi/gold_daily_summary.csv"
spark = SparkSession.builder \
    .appName("weather-Ledger-Gold") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

daily = (spark.table(SILVER_TABLE).withColumn("observation_date", to_date(col("observed_at")))
         .groupBy("station_id", "observation_date")
         .agg(count("event_id").alias("num_observations"),
              avg("temperature_c").alias("avg_temperature_c"),
              min("temperature_c").alias("min_temperature_c"),
              max("temperature_c").alias("max_temperature_c"),
              stddev("temperature_c").alias("stddev_temperature_c"),
              avg("humidity_pct").alias("avg_humidity_pct"),
              min("humidity_pct").alias("min_humidity_pct"),
              max("humidity_pct").alias("max_humidity_pct"),
              stddev("humidity_pct").alias("stddev_humidity_pct"),
              avg("wind_speed_kmh").alias("avg_wind_speed_kmh"),
              min("wind_speed_kmh").alias("min_wind_speed_kmh"),
              max("wind_speed_kmh").alias("max_wind_speed_kmh"),
              stddev("wind_speed_kmh").alias("stddev_wind_speed_kmh"),
              sum("precipitation_mm").alias("total_precipitation_mm"))
         )

daily.createOrReplaceTempView("daily_summary")

if not spark.catalog.tableExists(GOLD_TABLE):
    daily.writeTo(GOLD_TABLE).using("iceberg").create()
else:
    spark.sql(f"""
        MERGE INTO {GOLD_TABLE} AS t
        USING daily_summary AS s
        ON t.station_id = s.station_id
        AND t.observation_date = s.observation_date
        WHEN MATCHED AND NOT (
            t.num_observations <=> s.num_observations AND
            t.avg_temperature_c <=> s.avg_temperature_c AND
            t.min_temperature_c <=> s.min_temperature_c AND
            t.max_temperature_c <=> s.max_temperature_c AND
            t.avg_humidity_pct <=> s.avg_humidity_pct AND
            t.min_humidity_pct <=> s.min_humidity_pct AND
            t.max_humidity_pct <=> s.max_humidity_pct AND
            t.avg_wind_speed_kmh <=> s.avg_wind_speed_kmh AND
            t.min_wind_speed_kmh <=> s.min_wind_speed_kmh AND
            t.max_wind_speed_kmh <=> s.max_wind_speed_kmh AND
            t.total_precipitation_mm <=> s.total_precipitation_mm) THEN
            UPDATE SET *
        WHEN NOT MATCHED THEN
            INSERT *
    """)

os.makedirs(os.path.dirname(OUTPUT), exist_ok=True)
rows = spark.table(GOLD_TABLE).orderBy("observation_date", "station_id").collect()

with open(OUTPUT, mode='w', newline='', encoding='utf-8') as file:
    writer = csv.DictWriter(file, fieldnames=spark.table(GOLD_TABLE).columns)
    writer.writeheader()
    for row in rows:
        writer.writerow(row.asDict())

print(f"Gold daily summary: {spark.table(GOLD_TABLE).count()} rows")
print(f"Gold daily summary exported to: {len(rows)} rows")
spark.stop()