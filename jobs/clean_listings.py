"""Step 4: clean the raw listings extract into the silver layer.

    spark-submit /home/iceberg/jobs/clean_listings.py

Reads the latest s3://boston/raw/listings/<date>/listings.parquet, written by db_to_s3.py.

silver.listings               one row per listing, typed and cleaned, quote fields flattened
silver.listing_price_items    one row per price line item from price_quote_raw
silver.listing_amenities      one row per (listing, amenity)
"""

import unicodedata

import boto3
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, datediff, explode, from_json, lower, posexplode, regexp_extract, regexp_replace, to_date, translate, trim, udf,
    when,
)
from pyspark.sql.types import StringType

BUCKET = "boston"

# price_quote_raw holds one JSON object per listing: {"quote": {...}}. Only the
# fields with data are listed; from_json skips the rest. Always null in the
# 2026-09-19 extract: date_match, service_fee, cleaning_fee, returned_checkin_date,
# returned_checkout_date. currency is always USD. Money arrives as JSON strings.
QUOTE_SCHEMA = """
quote STRUCT<
    requested_checkin_date STRING,
    requested_checkout_date STRING,
    total_price STRING,
    price_per_night STRING,
    is_available BOOLEAN,
    is_monthly_priced BOOLEAN,
    taxes STRING,
    discount_amount STRING,
    nightly_subtotal STRING,
    discounted_subtotal STRING,
    raw_price_line_items ARRAY<STRUCT<amount STRING, item_type STRING, description STRING, price_string STRING>>
>
"""


# StringType(), not "string": Spark needs a running session to parse a type string, and
# this decorator runs at import, before main() creates the session.
@udf(StringType())
def norm_key(s):
    """Normalize a join key: drop accents, trim and collapse spaces, uppercase.
    Same function as in raw_to_silver.py, so listings match silver.neighbourhoods."""
    if s is None:
        return None
    s = unicodedata.normalize("NFKD", s)
    s = "".join(ch for ch in s if not unicodedata.combining(ch))
    return " ".join(s.split()).upper() or None


def latest_raw_path():
    """s3a path of the newest listings extract, as in raw_to_silver.py: date folders are ISO
    dates, so max() is the newest. A run that crosses midnight still finds its own extract."""
    pages = boto3.client("s3").get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=f"raw/listings/")
    keys = [o["Key"] for p in pages for o in p.get("Contents", []) if o["Key"].endswith(f"/listings.parquet")]
    # s3a://, not s3://: Spark reads plain files through Hadoop's S3A connector.
    return f"s3a://boston/{max(keys)}"


def write(df, table):
    # createOrReplace makes the table on the first run and swaps in the new data
    # after that; Iceberg keeps the old files reachable through earlier snapshots.
    df.writeTo(table).createOrReplace()
    print(f"{table}: {df.sparkSession.table(table).count()} rows")

def clean_listings(raw):
    """cleans the listings.parquet from s3 -> cleaned iceberg table
    Left out because they are empty in every row: neighborhood_overview,
    host_since, host_response_time, host_response_rate, host_acceptance_rate,
    host_thumbnail_url, host_neighbourhood, host_total_listings_count,
    neighbourhood, neighbourhood_group_cleansed, bathrooms (rebuilt below from
    bathrooms_text), calendar_updated, instant_bookable. host_verifications is
    the text "None" in every row. price_quote_raw is parsed into price_quote_* columns and price_items table.
    amenities moves to its own table (see amenities below).
    """
    quote = from_json("price_quote_raw", QUOTE_SCHEMA)["quote"]

    return raw.select(
        #listing cols
        col("id").cast("bigint").alias("id"),
        "listing_url",
        col("scrape_id").cast("bigint").alias("scrape_id"),
        to_date("last_scraped").alias("last_scraped"),
        "source",
        trim("name").alias("name"),
        regexp_replace(regexp_replace("description", r"<br\s*/?>", "\n"), r"</?b>", "").alias("description"),
        "picture_url",

        #host cols
        col("host_id").cast("bigint").alias("host_id"),
        "host_url",
        col("host_profile_id").cast("bigint").alias("host_profile_id"),
        "host_profile_url",
        trim("host_name").alias("host_name"),
        col("hosts_time_as_user_years").cast("int").alias("hosts_time_as_user_years"),
        col("hosts_time_as_user_months").cast("int").alias("hosts_time_as_user_months"),
        col("hosts_time_as_host_years").cast("int").alias("hosts_time_as_host_years"),
        col("hosts_time_as_host_months").cast("int").alias("hosts_time_as_host_months"),
        "host_location",
        "host_about",
        when(col("host_is_superhost") == "t", True).when(col("host_is_superhost") == "f", False).alias("host_is_superhost"),
        "host_picture_url",
        col("host_listings_count").cast("int").alias("host_listings_count"),
        when(col("host_has_profile_pic") == "t", True).when(col("host_has_profile_pic") == "f", False).alias("host_has_profile_pic"),
        when(col("host_identity_verified") == "t", True).when(col("host_identity_verified") == "f", False).alias("host_identity_verified"),

        #location (raw neighborhood is empty across all rows, so using cleaned one )
        col("neighbourhood_cleansed").alias("neighbourhood"),
        norm_key(col("neighbourhood_cleansed")).alias("neighbourhood_key"),  # join key to silver.neighbourhoods
        col("latitude").cast("double").alias("latitude"),
        col("longitude").cast("double").alias("longitude"),

        #property
        "property_type",
        "room_type",
        col("accommodates").cast("int").alias("accommodates"),
        # "1.5 shared baths" -> 1.5; "Half-bath", "Shared half-bath" -> 0.5
        when(lower("bathrooms_text").contains("half-bath"), 0.5).otherwise(regexp_extract("bathrooms_text", r"^([\d.]+)", 1).cast("double")).alias("bathrooms"),
        lower("bathrooms_text").contains("shared").alias("bathrooms_shared"),
        "bathrooms_text",
        col("bedrooms").cast("int").alias("bedrooms"),
        col("beds").cast("int").alias("beds"),

        #strip $ and , from price
        translate("price", "$,", "").cast("decimal(10,2)").alias("price"),

        #price quote- one priced stay per listing, from the flat price_quote_* columns
        to_date("price_quote_checkin_date").alias("price_quote_checkin_date"),
        to_date("price_quote_checkout_date").alias("price_quote_checkout_date"),
        datediff(to_date("price_quote_checkout_date"), to_date("price_quote_checkin_date")).alias("price_quote_nights"),
        col("price_quote_total_price").cast("decimal(10,2)").alias("price_quote_total_price"),
        col("price_quote_price_per_night").cast("decimal(10,2)").alias("price_quote_price_per_night"),

        # the same four values from the JSON, kept to catch a mismatch with the flat
        # columns. The JSON totals have 3 decimals; the cast rounds them to cents.
        to_date(quote["requested_checkin_date"]).alias("price_quote_raw_requested_checkin_date"),
        to_date(quote["requested_checkout_date"]).alias("price_quote_raw_requested_checkout_date"),
        quote["total_price"].cast("decimal(10,2)").alias("price_quote_raw_total_price"),
        quote["price_per_night"].cast("decimal(10,2)").alias("price_quote_raw_price_per_night"),

        # fields only the JSON has
        quote["is_available"].alias("price_quote_raw_is_available"),
        quote["is_monthly_priced"].alias("price_quote_raw_is_monthly_priced"),
        quote["nightly_subtotal"].cast("decimal(10,2)").alias("price_quote_raw_nightly_subtotal"),
        quote["discount_amount"].cast("decimal(10,2)").alias("price_quote_raw_discount_amount"),
        quote["discounted_subtotal"].cast("decimal(10,2)").alias("price_quote_raw_discounted_subtotal"),
        quote["taxes"].cast("decimal(10,2)").alias("price_quote_raw_taxes"),

        #night mins and maxes
        col("minimum_nights").cast("int").alias("minimum_nights"),
        col("maximum_nights").cast("int").alias("maximum_nights"),
        col("minimum_minimum_nights").cast("int").alias("minimum_minimum_nights"),
        col("maximum_minimum_nights").cast("int").alias("maximum_minimum_nights"),
        col("minimum_maximum_nights").cast("int").alias("minimum_maximum_nights"),
        col("maximum_maximum_nights").cast("int").alias("maximum_maximum_nights"),
        col("minimum_nights_avg_ntm").cast("double").alias("minimum_nights_avg_ntm"),
        col("maximum_nights_avg_ntm").cast("double").alias("maximum_nights_avg_ntm"),

        #availability
        when(col("has_availability") == "t", True).when(col("has_availability") == "f", False).alias("has_availability"),
        col("availability_30").cast("int").alias("availability_30"),
        col("availability_60").cast("int").alias("availability_60"),
        col("availability_90").cast("int").alias("availability_90"),
        col("availability_365").cast("int").alias("availability_365"),
        col("availability_eoy").cast("int").alias("availability_eoy"),
        to_date("calendar_last_scraped").alias("calendar_last_scraped"),

        #reviews
        col("number_of_reviews").cast("int").alias("number_of_reviews"),
        col("number_of_reviews_ltm").cast("int").alias("number_of_reviews_ltm"),
        col("number_of_reviews_l30d").cast("int").alias("number_of_reviews_l30d"),
        col("number_of_reviews_ly").cast("int").alias("number_of_reviews_ly"),
        to_date("first_review").alias("first_review"),
        to_date("last_review").alias("last_review"),
        col("review_scores_rating").cast("double").alias("review_scores_rating"),
        col("review_scores_accuracy").cast("double").alias("review_scores_accuracy"),
        col("review_scores_cleanliness").cast("double").alias("review_scores_cleanliness"),
        col("review_scores_checkin").cast("double").alias("review_scores_checkin"),
        col("review_scores_communication").cast("double").alias("review_scores_communication"),
        col("review_scores_location").cast("double").alias("review_scores_location"),
        col("review_scores_value").cast("double").alias("review_scores_value"),
        col("reviews_per_month").cast("double").alias("reviews_per_month"),

        # estimates
        col("estimated_occupancy_l365d").cast("int").alias("estimated_occupancy_l365d"),
        col("estimated_revenue_l365d").cast("decimal(12,2)").alias("estimated_revenue_l365d"),

        "license",

        # host listing counts
        col("calculated_host_listings_count").cast("int").alias("calculated_host_listings_count"),
        col("calculated_host_listings_count_entire_homes").cast("int").alias("calculated_host_listings_count_entire_homes"),
        col("calculated_host_listings_count_private_rooms").cast("int").alias("calculated_host_listings_count_private_rooms"),
        col("calculated_host_listings_count_shared_rooms").cast("int").alias("calculated_host_listings_count_shared_rooms"),
    )


def price_items(raw):
    """raw listings -> one row per line item in price_quote_raw.

    A quote's line items are its price breakdown, e.g. "3 nights x $189.00",
    "Last-minute discount", "Price after discount". posexplode keeps their order
    (line_number 0, 1, ...); a listing without a quote has no rows here.
    price_string ("$1,234.00 USD") repeats amount as text, so it is left out.
    """
    items = raw.select(
        col("id").cast("bigint").alias("listing_id"),
        posexplode(from_json("price_quote_raw", QUOTE_SCHEMA)["quote"]["raw_price_line_items"]).alias("line_number", "item"),
    )

    return items.select(
        "listing_id",
        "line_number",
        col("item")["item_type"].alias("item_type"),
        col("item")["description"].alias("description"),
        col("item")["amount"].cast("decimal(10,2)").alias("amount"),
    )


def amenities(raw):
    """raw listings -> one row per amenity a listing offers.

    amenities is a JSON list of names: ["Wifi", "Kitchen", ...]. Names are kept
    as written: many of the 1,438 distinct ones carry a brand or detail
    ("Wifi – 45 Mbps", "Thermador gas stove"); a few start with a space, so they
    are trimmed.
    """
    items = raw.select(
        col("id").cast("bigint").alias("listing_id"),
        explode(from_json("amenities", "array<string>")).alias("amenity"),
    )

    return items.select(
        "listing_id",
        trim("amenity").alias("amenity"),
    )


def remove_duplicates(df, keys, name):
    """Drop rows that repeat the key columns, keeping one, and print how many went.

    A listing id is one listing, so a repeat is the same listing extracted twice
    and is removed rather than flagged. The counts go in the Step 4 report.
    """
    before = df.count()
    deduped = df.dropDuplicates(keys)
    after = deduped.count()
    print(f"{name}: {before} rows, {before - after} duplicates on {keys} removed, {after} kept")
    return deduped


def main():
    spark = SparkSession.builder.appName("clean-listings").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    path = latest_raw_path()
    raw_data = spark.read.parquet(path)
    print(f"{path}: {raw_data.count()} rows")

    listings = remove_duplicates(clean_listings(raw_data), ["id"], "listings")
    listing_price_items = remove_duplicates(price_items(raw_data), ["listing_id", "line_number"], "listing_price_items")
    listing_amenities = remove_duplicates(amenities(raw_data), ["listing_id", "amenity"], "listing_amenities")

    write(listings, "silver.listings")
    write(listing_price_items, "silver.listing_price_items")
    write(listing_amenities, "silver.listing_amenities")

    spark.stop()


if __name__ == "__main__":
    main()
 