import os
import re
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, concat_ws, to_date, year, month, lit
from pyspark.sql.types import StructType, StructField, IntegerType, FloatType, StringType
from pyspark.sql import Row

BASE_PATH = "D:/Ciclo 9/BIG DATA/Unidad 1/PROYECTO/spark-lab"
INPUT_PATH = f"{BASE_PATH}/data/senamhi"
OUTPUT_PATH = f"{BASE_PATH}/artifacts/weather_data"
METADATA_PATH = f"{BASE_PATH}/artifacts/stations_metadata.parquet"

spark = SparkSession.builder \
    .appName("SENAMHI_ETL") \
    .master("local[*]") \
    .config("spark.sql.adaptive.enabled", "true") \
    .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
    .config("spark.sql.parquet.compression.codec", "snappy") \
    .getOrCreate()

print("Spark listo")
print(f"Input : {INPUT_PATH}")
print(f"Output: {OUTPUT_PATH}")

def extract_metadata_from_filename(filepath):
    base = os.path.basename(filepath)
    name_without_ext = base.replace('.txt', '')
    parts = name_without_ext.split('-')
    if len(parts) >= 4:
        district = parts[-1]
        province = parts[-2]
        department = parts[-3]
        station_name = '-'.join(parts[:-3])
        return (station_name, department, province, district)
    else:
        raise ValueError(f"Formato inesperado: {base}")

def parse_line(line):
    parts = line.strip().split()
    if len(parts) != 6:
        return None
    try:
        y = int(parts[0])
        m = int(parts[1])
        d = int(parts[2])
        p = float(parts[3]) if parts[3] != '-99.9' else None
        tx = float(parts[4]) if parts[4] != '-99.9' else None
        tn = float(parts[5]) if parts[5] != '-99.9' else None
        return (y, m, d, p, tx, tn)
    except:
        return None

def process_file(content, filepath):
    station_name, department, province, district = extract_metadata_from_filename(filepath)
    rows = []
    for line in content.split('\n'):
        parsed = parse_line(line)
        if parsed:
            y, m, d, p, tx, tn = parsed
            rows.append(Row(
                station_name=station_name,
                department=department,
                province=province,
                district=district,
                year=y,
                month=m,
                day=d,
                precip=p,
                tmax=tx,
                tmin=tn
            ))
    return rows

file_rdd = spark.sparkContext.wholeTextFiles(f"{INPUT_PATH}/*.txt")
df_files = file_rdd.toDF(["filepath", "content"])

print("Archivos encontrados:", df_files.count())

rdd_flat = df_files.rdd.flatMap(lambda row: process_file(row.content, row.filepath))
df_weather = spark.createDataFrame(rdd_flat)

print("Registros totales:", df_weather.count())

df_weather = df_weather.filter(
    (col("month").between(1, 12)) & 
    (col("day").between(1, 31))
)

df_weather = df_weather.withColumn(
    "date",
    to_date(concat_ws("-", col("year"), col("month"), col("day")), "yyyy-M-d")
)

print("Registros limpios:", df_weather.count())
df_weather.show(5, truncate=False)

import shutil
shutil.rmtree(OUTPUT_PATH, ignore_errors=True)

df_weather.write \
    .mode("overwrite") \
    .partitionBy("department", "province", "district", "year") \
    .option("compression", "snappy") \
    .parquet(OUTPUT_PATH)

print(f"Datos guardados en {OUTPUT_PATH}")

df_stations = df_weather.select("station_name", "department", "province", "district").distinct()
df_stations.write.mode("overwrite").parquet(METADATA_PATH)

print("Estaciones unicas:", df_stations.count())
df_stations.show(10, truncate=False)

print("Estructura de salida:")
for root, dirs, files in os.walk(OUTPUT_PATH):
    level = root.replace(OUTPUT_PATH, '').count(os.sep)
    indent = ' ' * 2 * level
    print(f"{indent}{os.path.basename(root)}/")
    if level < 2:
        subindent = ' ' * 2 * (level + 1)
        for file in files[:3]:
            print(f"{subindent}{file}")

df_sibayo = spark.read.parquet(OUTPUT_PATH) \
    .filter((col("department") == "AREQUIPA") &
            (col("province") == "CAYLLOMA") &
            (col("district") == "SIBAYO") &
            (col("year") == 1946))

print("Registros Sibayo 1946:", df_sibayo.count())
df_sibayo.select("date", "tmax", "tmin", "precip").show(10)

spark.stop()