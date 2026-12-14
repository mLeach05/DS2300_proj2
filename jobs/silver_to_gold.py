"""Step 5: join listings, crime and neighbourhoods, then build the gold table.

    spark-submit /home/iceberg/jobs/silver_to_gold.py

Places every crime in the neighbourhood its coordinates fall in (in memory, not saved),
then writes gold.neighbourhood_summary: one row per Boston neighbourhood with its listing counts,
prices and review scores, and its crime over the 12 months before the listings scrape.
Join and row counts print at the end.
"""
import json

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.functions import udf
from shapely.geometry import Point, shape

spark = SparkSession.builder.appName("silver-to-gold").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
report = {}


def save(df, table):
    df.writeTo(table).createOrReplace()      # creates on the first run, replaces the data on reruns
    report[f"{table} rows"] = spark.table(table).count()


# Offense descriptions that are not crimes. Each is listed in full, as it appears in
# silver.crime (trimmed, uppercase), so the split can be checked against the data.
SERVICE_CALLS = [
    # medical and welfare
    "SICK ASSIST", "SICK ASSIST - DRUG RELATED ILLNESS", "SICK/INJURED/MEDICAL - PERSON",
    "SICK/INJURED/MEDICAL - POLICE", "SUDDEN DEATH", "DEATH INVESTIGATION", "SUICIDE / SUICIDE ATTEMPT",
    "PRISONER - SUICIDE / SUICIDE ATTEMPT", "INJURY BICYCLE NO M/V INVOLVED",
    "CHILD REQUIRING ASSISTANCE (FOMERLY CHINS)", "TRUANCY / RUNAWAY", "PROTECTIVE CUSTODY / SAFEKEEPING",
    "DRUNKENNESS",
    # lost, found and recovered property
    "PROPERTY - LOST/ MISSING", "PROPERTY - FOUND", "PROPERTY - LOST THEN LOCATED", "PROPERTY - ACCIDENTAL DAMAGE",
    "PROPERTY - STOLEN THEN RECOVERED", "M/V PLATES - LOST", "FIREARM/WEAPON - LOST", "EXPLOSIVES - TURNED IN OR FOUND",
    "RECOVERED - MV RECOVERED IN BOSTON (STOLEN OUTSIDE BOSTON)",
    "RECOVERED - MV RECOVERED IN BOSTON (STOLEN IN BOSTON) MUST BE SUPPLEMENTAL",
    # missing persons
    "MISSING PERSON", "MISSING PERSON - LOCATED", "MISSING PERSON - NOT REPORTED - LOCATED",
    # towing and traffic accidents (leaving the scene is a crime and stays)
    "TOWED MOTOR VEHICLE", "M/V ACCIDENT - PROPERTY DAMAGE", "M/V ACCIDENT - OTHER", "M/V ACCIDENT - PERSONAL INJURY",
    "M/V ACCIDENT - INVOLVING PEDESTRIAN - INJURY", "M/V ACCIDENT - INVOLVING PEDESTRIAN - NO INJURY",
    "M/V ACCIDENT - INVOLVING BICYCLE - INJURY", "M/V ACCIDENT - INVOLVING BICYCLE - NO INJURY",
    "M/V ACCIDENT - OTHER CITY VEHICLE", "M/V ACCIDENT - POLICE VEHICLE",
    # other non-criminal calls
    "FIRE REPORT", "FIRE REPORT/ALARM - FALSE", "ANIMAL INCIDENTS (DOG BITES, LOST DOG, ETC)", "AIRCRAFT INCIDENTS",
    "HARBOR INCIDENT / VIOLATION", "DANGEROUS OR HAZARDOUS CONDITION", "LANDLORD - TENANT", "VERBAL DISPUTE",
    "JUSTIFIABLE HOMICIDE", "FIREARM/WEAPON - ACCIDENTAL INJURY / DEATH",
]
# Police work rather than a reported crime: investigations, warrants, evidence.
POLICE_ACTIVITY = [
    "INVESTIGATE PERSON", "INVESTIGATE PROPERTY", "WARRANT ARREST - OUTSIDE OF BOSTON WARRANT",
    "WARRANT ARREST - BOSTON WARRANT (MUST BE SUPPLEMENTAL)", "SEARCH WARRANT", "SERVICE TO OTHER AGENCY",
    "FUGITIVE FROM JUSTICE", "BALLISTICS EVIDENCE/FOUND", "FIREARM/WEAPON - FOUND OR CONFISCATED",
]
offense_category = (F.when(F.col("offense_description").isin(*SERVICE_CALLS), "service_call")
                    .when(F.col("offense_description").isin(*POLICE_ACTIVITY), "police_activity")
                    .otherwise("crime"))

L = spark.table("silver.listings")
C = spark.table("silver.crime")
N = spark.table("silver.neighbourhoods")

# ------------------------------------------------- 5a. place each crime in a neighbourhood
# Crime has no neighbourhood column, so each incident gets the key of the polygon its
# coordinates fall inside. Each row also gets its offense_category: crime, service_call
# or police_activity.
polys = [(r["neighbourhood_key"], shape(json.loads(r["geometry_json"]))) for r in N.collect()]
bc = spark.sparkContext.broadcast(polys)


@udf("string")
def locate(x, y):
    if x is None or y is None:
        return None
    pt = Point(x, y)
    return next((k for k, g in bc.value if g.contains(pt)), None)


# Kept in memory only, not written to the lake: the gold table is its only use.
# cache() so the UDF runs once, not once per count below.
CL = C.withColumn("neighbourhood_key", locate("lon", "lat")).withColumn("offense_category", offense_category).cache()

# ------------------------------------------------------------- 5b. rows that do not join
report["crime rows with no usable coordinates"] = CL.filter("lat is null").count()
report["crime rows with coordinates outside every polygon"] = CL.filter("lat is not null and neighbourhood_key is null").count()
report["listings whose neighbourhood is not in silver.neighbourhoods"] = L.join(N, "neighbourhood_key", "left_anti").count()
report["neighbourhoods with zero listings"] = N.join(L, "neighbourhood_key", "left_anti").count()
report["neighbourhoods with zero crime"] = N.join(CL, "neighbourhood_key", "left_anti").count()

# ---------------------------------------------------------------- 5c. crime per neighbourhood
# Listings are one snapshot, so crime is limited to the 12 months before the scrape date.
scrape_date = L.agg(F.max("last_scraped")).first()[0]
window_start = F.add_months(F.lit(scrape_date), -12)
in_window = (F.to_date("occurred_on") > window_start) & (F.to_date("occurred_on") <= F.lit(scrape_date))
CW = CL.filter(F.col("neighbourhood_key").isNotNull() & in_window)
report["crime rows located, outside the 12-month window"] = CL.filter(F.col("neighbourhood_key").isNotNull() & ~in_window).count()
report["crime rows located and in the 12-month window"] = CW.count()
for r in CW.groupBy("offense_category").count().orderBy("offense_category").collect():
    report[f"  of which {r['offense_category']}"] = r["count"]

# Counts cover crimes only: service calls and police activity are left out.
# Violent = assault (simple and aggravated), robbery and murder; Boston's public data leaves
# out sex offences. Theft = larceny of every kind, auto theft, burglary, breaking and entering.
# Shootings are counted from the shooting flag on every row, whatever its category: most
# flagged rows are logged as INVESTIGATE PROPERTY or BALLISTICS EVIDENCE/FOUND.
is_crime = F.col("offense_category") == "crime"
violent = is_crime & F.col("offense_description").rlike("ASSAULT|ROBBERY|MURDER")
theft = is_crime & F.col("offense_description").rlike("LARCENY|AUTO THEFT|BURGLARY|BREAKING AND ENTERING")
crime_by_nb = CW.groupBy("neighbourhood_key").agg(
    F.sum(is_crime.cast("int")).alias("crimes_12m"),
    F.sum(violent.cast("int")).alias("violent_crimes_12m"),
    F.sum(theft.cast("int")).alias("theft_crimes_12m"),
    F.sum(F.col("shooting").cast("int")).alias("shooting_incidents_12m"),
)

# ------------------------------------------------------------- 5d. listings per neighbourhood
# Columns are split by room type, not property type: 29 property types leave most
# neighbourhood x type cells with under 5 listings, while entire homes and private rooms
# cover 98% of listings. Hotel (85) and shared (5) rooms are rare, so their medians are
# null in most neighbourhoods and rest on very few listings where present.
price = F.col("price").cast("double")
is_entire = F.col("room_type") == "Entire home/apt"
is_private = F.col("room_type") == "Private room"
is_hotel = F.col("room_type") == "Hotel room"
is_shared = F.col("room_type") == "Shared room"
REVIEW_SCORES = ["rating", "accuracy", "cleanliness", "checkin", "communication", "location", "value"]

listings_by_nb = L.groupBy("neighbourhood_key").agg(
    F.count("*").alias("n_listings"),
    F.sum(is_entire.cast("int")).alias("n_entire_home"),
    F.sum(is_private.cast("int")).alias("n_private_room"),
    F.sum(is_hotel.cast("int")).alias("n_hotel_room"),
    F.sum(is_shared.cast("int")).alias("n_shared_room"),
    F.percentile_approx(price, 0.5).alias("median_price"),          # null prices (~20% of listings) are ignored
    F.percentile_approx(F.when(is_entire, price), 0.5).alias("median_price_entire_home"),
    F.percentile_approx(F.when(is_private, price), 0.5).alias("median_price_private_room"),
    F.percentile_approx(F.when(is_hotel, price), 0.5).alias("median_price_hotel_room"),
    F.percentile_approx(F.when(is_shared, price), 0.5).alias("median_price_shared_room"),
    F.count("review_scores_rating").alias("n_rated_listings"),     # listings with no reviews have no scores
    *[F.round(F.avg(f"review_scores_{s}"), 3).alias(f"avg_review_{s}") for s in REVIEW_SCORES],
)

# ------------------------------------------------------------------------- 5e. gold table
# gold.neighbourhood_summary: one row per neighbourhood in silver.neighbourhoods (26),
# keyed by neighbourhood_key. Neighbourhoods with no listings or no crime keep their row,
# with zero counts and null medians and averages.
summary = (N.select("neighbourhood_key", "neighbourhood", F.round("area_km2", 3).alias("area_km2"))
           .join(listings_by_nb, "neighbourhood_key", "left")
           .join(crime_by_nb, "neighbourhood_key", "left")
           .fillna(0, ["n_listings", "n_entire_home", "n_private_room", "n_hotel_room", "n_shared_room",
                       "n_rated_listings",
                       "crimes_12m", "violent_crimes_12m", "theft_crimes_12m", "shooting_incidents_12m"])
           .withColumn("listings_per_km2", F.round(F.col("n_listings") / F.col("area_km2"), 2))
           .withColumn("crimes_per_km2", F.round(F.col("crimes_12m") / F.col("area_km2"), 2))
           .withColumn("violent_per_km2", F.round(F.col("violent_crimes_12m") / F.col("area_km2"), 2))
           .withColumn("theft_per_km2", F.round(F.col("theft_crimes_12m") / F.col("area_km2"), 2))
           .withColumn("crime_window_start", F.to_date(window_start))
           .withColumn("crime_window_end", F.lit(scrape_date)))
save(summary, "gold.neighbourhood_summary")

print("\n===== step 5 row counts =====")
print(f"crime window: 12 months up to the listings scrape date, {scrape_date}")
for k, v in report.items():
    print(f"{k}: {v:,}")
spark.stop()
