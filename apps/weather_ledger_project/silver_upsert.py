from pyspark.sql import SparkSession
from pyspark.sql.window import Window
from pyspark.sql.functions import col, row_number

BRONZE_TABLE = "local.weather.bronze_events"
SILVER_TABLE = "local.weather.silver_events"

spark = SparkSession.builder \
    .appName("weather-Ledger-Silver") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

latest = Window.partitionBy("station_id", "observed_at").orderBy(
    col("revision").desc(), col("ingested_at").desc(), col("event_id").desc())

updates = (spark.table(BRONZE_TABLE)
           .filter(col("temperature_c").between(-80, 80) &
                   col("humidity_pct").between(0, 100) &
                   col("wind_speed_kmh").between(0, 400) &
                   (col("precipitation_mm") >= 0))
           .withColumn("rn", row_number().over(latest)).filter(col("rn") == 1).drop("rn")
           )

updates.createOrReplaceTempView("updates")

if not spark.catalog.tableExists(SILVER_TABLE):
    updates.writeTo(SILVER_TABLE).using("iceberg").create()
else:
    spark.sql(f"""
        MERGE INTO {SILVER_TABLE} AS t
        USING updates AS s
        ON t.station_id = s.station_id
        AND t.observed_at = s.observed_at
        WHEN MATCHED AND (s.revision > t.revision OR
            (s.revision = t.revision AND s.ingested_at > t.ingested_at)) THEN
            UPDATE SET *
        WHEN NOT MATCHED THEN
            INSERT *
    """)

print(f"Silver current observations: {spark.table(SILVER_TABLE).count()} rows")
spark.stop()