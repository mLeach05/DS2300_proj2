"""Step 5: join listings, crime and neighbourhoods, then build the gold tables.

    spark-submit /home/iceberg/jobs/silver_to_gold.py

Needs shapely in the Spark image (pip install shapely, or add it to spark/requirements.txt).
Writes silver.crime_located, gold.price_vs_crime and gold.ratings_vs_crime.
"""
import json

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.functions import udf
from shapely.geometry import Point, shape

spark = SparkSession.builder.appName("silver-to-gold").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
spark.sql("CREATE DATABASE IF NOT EXISTS gold LOCATION 's3://warehouse/gold'")
report = {}


def save(df, table):
    if spark.catalog.tableExists(table):
        df.writeTo(table).overwrite(F.lit(True))
    else:
        df.writeTo(table).create()
    report[f"{table} rows"] = spark.table(table).count()


L = spark.table("silver.listings")
C = spark.table("silver.crime")
N = spark.table("silver.neighbourhoods")
P = spark.table("silver.neighbourhood_polygons")

# 5a. give each crime row a neighbourhood by checking which of the 26 polygons contains its point
polys = [(r["neighbourhood_key"], shape(json.loads(r["geometry_json"]))) for r in P.collect()]
bc = spark.sparkContext.broadcast(polys)


@udf("string")
def locate(x, y):
    if x is None or y is None:
        return None
    pt = Point(x, y)
    return next((k for k, g in bc.value if g.contains(pt)), None)


save(C.withColumn("neighbourhood_key", locate("lon", "lat")), "silver.crime_located")
CL = spark.table("silver.crime_located")

# 5b. rows that do not join
report["crime rows with no usable coordinates"] = CL.filter("lat is null").count()
report["crime rows with coordinates outside every polygon"] = CL.filter("lat is not null and neighbourhood_key is null").count()
report["listings whose neighbourhood is not in the polygon table"] = L.join(N, "neighbourhood_key", "left_anti").count()
report["neighbourhoods with zero listings"] = N.join(L, "neighbourhood_key", "left_anti").count()
report["neighbourhoods with zero crime"] = N.join(CL, "neighbourhood_key", "left_anti").count()

# 5c. gold tables
violent = F.col("offense_description").rlike("ASSAULT|ROBBERY|HOMICIDE|MURDER|RAPE|SHOOT")
crime_by_nb = (CL.filter("neighbourhood_key is not null").groupBy("neighbourhood_key").agg(
    F.count("*").alias("incidents"),
    F.sum(F.col("shooting").cast("int")).alias("shooting_incidents"),
    F.sum(violent.cast("int")).alias("violent_incidents"),
))
listings_by_nb = L.groupBy("neighbourhood_key").agg(
    F.count("*").alias("n_listings"),
    F.percentile_approx("price", 0.5).alias("median_price"),
    F.avg("review_scores_rating").alias("avg_review_rating"),
    F.avg("review_scores_location").alias("avg_review_location"),
)

# gold.price_vs_crime: one row per neighbourhood
price_crime = (N.select("neighbourhood_key", "neighbourhood")
               .join(listings_by_nb, "neighbourhood_key", "left")
               .join(crime_by_nb, "neighbourhood_key", "left")
               .fillna(0, ["n_listings", "incidents", "shooting_incidents", "violent_incidents"])
               .withColumn("incidents_per_listing",
                           F.when(F.col("n_listings") > 0, F.col("incidents") / F.col("n_listings"))))
save(price_crime, "gold.price_vs_crime")

# gold.ratings_vs_crime: one row per listing, with its neighbourhood's crime totals
ratings_crime = (L.select("id", "neighbourhood_key", "room_type", "price", "review_scores_rating",
                          "review_scores_location", "number_of_reviews", "number_of_reviews_ltm")
                 .join(crime_by_nb, "neighbourhood_key", "left"))
save(ratings_crime, "gold.ratings_vs_crime")

print("\n===== step 5 row counts =====")
for k, v in report.items():
    print(f"{k}: {v:,}")
spark.stop()
