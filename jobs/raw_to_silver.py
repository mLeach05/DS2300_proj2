"""Step 4: raw files in S3 -> cleaned silver Iceberg tables.

    spark-submit /home/iceberg/jobs/raw_to_silver.py

Reads the latest s3://boston/raw/<dataset>/<date>/ folder for each dataset and writes
silver.listings, silver.crime, silver.neighbourhoods and silver.neighbourhood_polygons.
Row counts (raw, duplicates, written) print at the end.
"""
import unicodedata

import boto3
from pyspark.sql import SparkSession, Window, functions as F
from pyspark.sql.functions import udf

BUCKET = "boston"
s3 = boto3.client("s3")
spark = SparkSession.builder.appName("raw-to-silver").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
spark.sql("CREATE DATABASE IF NOT EXISTS silver LOCATION 's3://warehouse/silver'")
report = {}


def raw_path(dataset, filename):
    """s3a path of the latest extract for a dataset."""
    pages = s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=f"raw/{dataset}/")
    keys = [o["Key"] for p in pages for o in p.get("Contents", []) if o["Key"].endswith("/" + filename)]
    return f"s3a://{BUCKET}/{max(keys)}"          # date folders are ISO, so max() is the latest


def save(df, table):
    """Create the table on the first run, overwrite its rows on reruns."""
    if spark.catalog.tableExists(table):
        df.writeTo(table).overwrite(F.lit(True))
    else:
        df.writeTo(table).create()
    report[f"{table} rows"] = spark.table(table).count()


@udf("string")
def norm_key(s):
    """Normalize a join key: drop accents, trim and collapse spaces, uppercase."""
    if s is None:
        return None
    s = unicodedata.normalize("NFKD", s)
    s = "".join(ch for ch in s if not unicodedata.combining(ch))
    return " ".join(s.split()).upper() or None


def clean(c):
    """Trim whitespace and turn empty strings into null."""
    t = F.trim(F.col(c))
    return F.when(t == "", None).otherwise(t)


# ---------------------------------------------------------------- listings
raw_l = spark.read.parquet(raw_path("listings", "listings.parquet"))
report["listings raw rows"] = raw_l.count()

LONG = ["id", "scrape_id", "host_id"]      # ids are too big for a 32-bit int
INT = """host_listings_count host_total_listings_count accommodates bedrooms beds minimum_nights maximum_nights
 minimum_minimum_nights maximum_minimum_nights minimum_maximum_nights maximum_maximum_nights availability_30
 availability_60 availability_90 availability_365 availability_eoy number_of_reviews number_of_reviews_ltm
 number_of_reviews_l30d number_of_reviews_ly calculated_host_listings_count
 calculated_host_listings_count_entire_homes calculated_host_listings_count_private_rooms
 calculated_host_listings_count_shared_rooms""".split()
DBL = """hosts_time_as_user_years hosts_time_as_user_months hosts_time_as_host_years hosts_time_as_host_months
 latitude longitude bathrooms minimum_nights_avg_ntm maximum_nights_avg_ntm estimated_occupancy_l365d
 estimated_revenue_l365d review_scores_rating review_scores_accuracy review_scores_cleanliness
 review_scores_checkin review_scores_communication review_scores_location review_scores_value
 reviews_per_month""".split()
MONEY = ["price", "price_quote_price_per_night", "price_quote_total_price"]
PCT = ["host_response_rate", "host_acceptance_rate"]
BOOL = ["host_is_superhost", "host_has_profile_pic", "host_identity_verified", "has_availability", "instant_bookable"]
DATE = ["last_scraped", "host_since", "calendar_last_scraped", "first_review", "last_review",
        "price_quote_checkin_date", "price_quote_checkout_date"]


def typed(c):
    col = clean(c)
    if c in LONG:  return col.cast("long").alias(c)
    if c in INT:   return col.cast("int").alias(c)
    if c in DBL:   return col.cast("double").alias(c)
    if c in MONEY: return F.regexp_replace(col, r"[$,]", "").cast("double").alias(c)
    if c in PCT:   return (F.regexp_replace(col, "%", "").cast("double") / 100).alias(c)
    if c in BOOL:  return F.when(col == "t", True).when(col == "f", False).alias(c)
    if c in DATE:  return col.cast("date").alias(c)
    return F.col(c).cast("string").alias(c)            # everything else stays a string


listings = raw_l.select(*[typed(c) for c in raw_l.columns])
listings = listings.withColumn("neighbourhood_key", norm_key("neighbourhood_cleansed"))
report["listings duplicate ids removed"] = listings.count() - listings.dropDuplicates(["id"]).count()
save(listings.dropDuplicates(["id"]), "silver.listings")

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
# Each document is one GeoJSON feature. Parent table holds the attributes, child table
# holds the polygon as a single JSON object (coordinates are not exploded further).
geo = spark.read.option("multiLine", True).json(raw_path("neighbourhoods", "neighbourhoods.json"))
feat = geo.select(
    F.col("properties.neighbourhood").alias("neighbourhood"),
    F.col("geometry.type").alias("geometry_type"),
    F.to_json("geometry").alias("geometry_json"),
).withColumn("neighbourhood_key", norm_key("neighbourhood"))
save(feat.select("neighbourhood_key", "neighbourhood", "geometry_type"), "silver.neighbourhoods")
save(feat.select("neighbourhood_key", "geometry_json"), "silver.neighbourhood_polygons")

print("\n===== step 4 row counts =====")
for k, v in report.items():
    print(f"{k}: {v:,}")
spark.stop()
