"""Step 4: raw files in S3 -> cleaned silver Iceberg tables.

    spark-submit /home/iceberg/jobs/raw_to_silver.py

Reads the latest s3://boston/raw/<dataset>/<date>/ folder for crime and neighbourhoods and writes
silver.crime and silver.neighbourhoods. Listings are cleaned
by clean_listings.py.
Row counts (raw, duplicates, written) print at the end.
"""
import json
import unicodedata

import boto3
from pyspark.sql import SparkSession, Window, functions as F
from pyspark.sql.functions import udf
from pyproj import Geod
from shapely.geometry import shape
from shapely.geometry.polygon import orient

BUCKET = "boston"
s3 = boto3.client("s3")
spark = SparkSession.builder.appName("raw-to-silver").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
report = {}


def raw_path(dataset, filename):
    """s3a path of the latest extract for a dataset."""
    pages = s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=f"raw/{dataset}/")
    keys = [o["Key"] for p in pages for o in p.get("Contents", []) if o["Key"].endswith("/" + filename)]
    return f"s3a://{BUCKET}/{max(keys)}"          # date folders are ISO, so max() is the latest


def save(df, table):
    """Write the table and record its row count."""
    df.writeTo(table).createOrReplace()      # creates on the first run, replaces the data on reruns
    report[f"{table} rows"] = spark.table(table).count()


@udf("string")
def norm_key(s):
    """Normalize a join key: drop accents, trim and collapse spaces, uppercase."""
    if s is None:
        return None
    s = unicodedata.normalize("NFKD", s)
    s = "".join(ch for ch in s if not unicodedata.combining(ch))
    return " ".join(s.split()).upper() or None


@udf("double")
def area_km2(geometry_json):
    """Area of a GeoJSON (Multi)Polygon in km2, measured on the WGS84 ellipsoid.

    The coordinates are lon/lat degrees, so pyproj's Geod computes the geodesic area
    directly instead of projecting to a flat map. It reads each polygon's orientation:
    orient() makes the outer ring counter-clockwise and holes clockwise, so the
    outer ring counts as positive area and holes are subtracted. A MultiPolygon is
    the sum of its polygons.
    """
    if geometry_json is None:
        return None
    geod = Geod(ellps="WGS84")
    geom = shape(json.loads(geometry_json))
    parts = getattr(geom, "geoms", [geom])
    #get area and divide by 1000000 to convert from m2 to km2
    return sum(geod.geometry_area_perimeter(orient(p, sign=1.0))[0] for p in parts) / 1e6


def clean(c):
    """Trim whitespace and turn empty strings into null."""
    t = F.trim(F.col(c))
    return F.when(t == "", None).otherwise(t)

# ------------------------------------------------------------------- crime
raw_c = spark.read.parquet(raw_path("crime", "crime.parquet"))
report["crime raw rows"] = raw_c.count()

lat = clean("lat").cast("double")
lon = clean("long").cast("double")
ok = lat.between(42, 43) & lon.between(-72, -70)        # blank, 0 and junk coords become null

crime = raw_c.select(
    clean("incident_number").alias("incident_number"),
    F.lpad(clean("offense_code"), 4, "0").alias("offense_code"),      # put the leading zero back on 3-digit codes
    clean("offense_code_group").alias("offense_code_group"),
    F.upper(clean("offense_description")).alias("offense_description"),
    F.upper(clean("district")).alias("district"),
    clean("reporting_area").alias("reporting_area"),
    F.coalesce(F.upper(clean("shooting")).isin("1", "Y", "TRUE"), F.lit(False)).alias("shooting"),
    F.to_timestamp(F.regexp_replace(F.trim(F.col("occurred_on_date")), r"[+-]\d{2}$", "")).alias("occurred_on"),
    clean("year").cast("int").alias("year"),
    clean("month").cast("int").alias("month"),
    clean("day_of_week").alias("day_of_week"),
    clean("hour").cast("int").alias("hour"),
    clean("ucr_part").alias("ucr_part"),
    F.upper(clean("street")).alias("street"),
    F.when(ok, lat).alias("lat"),
    F.when(ok, lon).alias("lon"),
)   # dropped "location" since it just repeats lat/long

# A duplicate is a row that matches another one on every column. Flag them, count them, then drop them.
crime = crime.withColumn("_row", F.monotonically_increasing_id())
w = Window.partitionBy(*[c for c in crime.columns if c != "_row"]).orderBy("_row")
crime = crime.withColumn("is_duplicate", F.row_number().over(w) > 1)
report["crime duplicate rows flagged + removed"] = crime.filter("is_duplicate").count()
save(crime.filter(~F.col("is_duplicate")).drop("is_duplicate", "_row"), "silver.crime")

# ----------------------------------------------------------- neighbourhoods
# Each document is one GeoJSON feature: one row per neighbourhood. The boundary stays one
# GeoJSON MultiPolygon value, since it is only used whole (crime location lookup and area).
geo = spark.read.option("multiLine", True).json(raw_path("neighbourhoods", "neighbourhoods.json"))
feat = geo.select(
    F.col("properties.neighbourhood").alias("neighbourhood"),
    F.col("geometry.type").alias("geometry_type"),
    F.to_json("geometry").alias("geometry_json"),
).withColumn("neighbourhood_key", norm_key("neighbourhood")) \
 .withColumn("area_km2", area_km2("geometry_json"))
save(feat.select("neighbourhood_key", "neighbourhood", "geometry_type", "area_km2", "geometry_json"),
     "silver.neighbourhoods")

print("\n===== step 4 row counts =====")
for k, v in report.items():
    print(f"{k}: {v:,}")
spark.stop()
