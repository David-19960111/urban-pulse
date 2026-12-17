"""Prueba local de la logica de ventanas (sin kafka): python tests/test_aggregation.py"""
import json 
import sys 
from pathlib import Path 

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "spark"))

from pyspark.sql import SparkSession
from streaming_job import aggregate_windows, parse_readings 

def reading(sensor, temp, aqi, ts):
    return json.dumps({"sensor_id": sensor, "temperature": temp, "humidity": 50.0,
                       "air_quality_index": aqi, "timestamp": ts})

spark = (SparkSession.builder.master("local[1]")
         .config("spark.sql.session.timeZone", "UTC").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
rows = [
    (reading("sensor-001", 20.0, 40, "2026-01-01T10:00:05.000+00:00"),),
    (reading("sensor-001", 30.0, 60, "2026-01-01T10:00:55.000+00:00"),),
    (reading("sensor-001", 25.0, 80, "2026-01-01T10:01:05.000+00:00"),),
    ("esto no es JSON",),
]
result = aggregate_windows(parse_readings(spark.createDataFrame(rows, ["value"])),
                           "1 minute", "30 seconds").orderBy("window_start")
result.show(truncate=False)
got = [(r.avg_temperature, r.avg_air_quality_index, r.readings) for r in result.collect()]
assert got == [(25.0, 50.0, 2), (25.0, 80.0, 1)], got
print("PRUEBA OK")
spark.stop()