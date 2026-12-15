"""Verification for every step of the pipeline, saved to jobs/verification_output/verification_results.txt.

    spark-submit /home/iceberg/jobs/verification.py
"""
import csv
import io
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

import boto3
import pyarrow.parquet as pq
import pymongo
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.functions import udf
from shapely.geometry import Point, shape

import db_to_s3

JOBS_DIR = Path(__file__).resolve().parent
DATA_DIR = Path("/home/iceberg/data")
SQL_DIR = JOBS_DIR / "sql"
OUT_FILE = JOBS_DIR / "verification_output" / "verification_results.txt"
BUCKET = db_to_s3.BUCKET

# dataset: (file in data/, file in s3, source system)
DATASETS = {
    "listings": ("listings.csv", "listings.parquet", "RDS Postgres airbnb.listings"),
    "crime": ("crime.csv", "crime.parquet", "RDS Postgres airbnb.crime"),
    "neighbourhoods": ("neighbourhoods.geojson", "neighbourhoods.json", "DocumentDB airbnb.neighbourhoods"),
}
SILVER = ["silver.listings", "silver.listing_price_items", "silver.listing_amenities",
          "silver.crime", "silver.neighbourhoods"]
GOLD = ["gold.neighbourhood_summary"]

spark = SparkSession.builder.appName("verification").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
s3 = boto3.client("s3")

sections = []
checks = []


def fmt(v):
    return f"{v:,}" if isinstance(v, int) and not isinstance(v, bool) else str(v)


def add_section(title, header, rows):
    sections.append((title, [header] + [[fmt(v) for v in r] for r in rows]))


def check(name, expected, actual):
    checks.append([name, fmt(expected), fmt(actual), "PASS" if expected == actual else "FAIL"])


def as_table(rows):
    widths = [max(len(r[i]) for r in rows) for i in range(len(rows[0]))]
    return "\n".join("  ".join(v.ljust(w) for v, w in zip(r, widths)).rstrip() for r in rows)


def file_rows(name):
    # csv module instead of counting lines, since listing descriptions have line breaks in them
    path = DATA_DIR / name
    if path.suffix == ".csv":
        csv.field_size_limit(sys.maxsize)
        with open(path, newline="", encoding="utf-8-sig") as f:
            return sum(1 for _ in csv.reader(f)) - 1
    return len(json.loads(path.read_text(encoding="utf-8"))["features"])


JDBC_URL = db_to_s3.jdbc_url()


def postgres_rows(table):
    return (spark.read.format("jdbc")
            .option("driver", "org.postgresql.Driver")
            .option("url", JDBC_URL)
            .option("user", db_to_s3.ETL_USER)
            .option("password", db_to_s3.ETL_PASSWORD)
            .option("query", f"SELECT count(*) AS n FROM {table}")
            .load().first()["n"])


def mongo_rows(collection):
    cluster = boto3.client("docdb").describe_db_clusters(
        DBClusterIdentifier=db_to_s3.DOC_INSTANCE)["DBClusters"][0]
    client = pymongo.MongoClient(host="floci-aws-docdb-crime-docdb", port=cluster["Port"],
                                 username=db_to_s3.MASTER_USER, password=db_to_s3.MASTER_PASSWORD)
    return client[db_to_s3.DB_NAME][collection].count_documents({})


def s3_keys(prefix):
    pages = s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix)
    return [o["Key"] for p in pages for o in p.get("Contents", [])]


def raw_state(dataset):
    # latest raw/<dataset>/<date>/ folder: files in it, manifest, and rows actually in the data file
    data_file = DATASETS[dataset][1]
    day = max(k.split("/")[2] for k in s3_keys(f"raw/{dataset}/"))
    folder = f"raw/{dataset}/{day}"
    manifest = json.loads(s3.get_object(Bucket=BUCKET, Key=f"{folder}/manifest.json")["Body"].read())
    body = s3.get_object(Bucket=BUCKET, Key=f"{folder}/{data_file}")["Body"].read()
    if data_file.endswith(".parquet"):
        rows = pq.ParquetFile(io.BytesIO(body)).metadata.num_rows
    else:
        rows = len(json.loads(body))
    return {"folder": folder,
            "files": sorted(k.rsplit("/", 1)[1] for k in s3_keys(folder + "/")),
            "rows": rows,
            "manifest_rows": manifest["row_count"],
            "manifest_source_rows": manifest["source_row_count"],
            "extracted_at": manifest["extracted_at"]}


#gets entries in raw data (data/*.csv)
in_files = {d: file_rows(f) for d, (f, _, _) in DATASETS.items()}

#pulls row counts from the mongo and postgres source systems
in_source = {d: mongo_rows(d) if d == "neighbourhoods" else postgres_rows(d) for d in DATASETS}

#gets raw counts from raw files in s3, as well as their manifests
before = {d: raw_state(d) for d in DATASETS}

#gets row counts from the silver tables in iceberg
table_rows = {t: spark.table(t).count() for t in SILVER}

#gets row counts from the gold table in iceberg
table_rows.update({t: spark.table(t).count() for t in GOLD})

L = spark.table("silver.listings")
C = spark.table("silver.crime")
N = spark.table("silver.neighbourhoods")
G = spark.table("gold.neighbourhood_summary")
raw_listing_ids = (spark.read.parquet(f"s3a://{BUCKET}/{before['listings']['folder']}/listings.parquet")
                   .select("id").distinct().count())
gold_listings = G.agg(F.sum("n_listings")).first()[0]

#rerun the loading from source -> s3, to ensure no duplicates
for table in ["listings", "crime"]:
    db_to_s3.extract_table(spark, JDBC_URL, table)
db_to_s3.extract_neighbourhoods()

#fetch rowcounts and manifests again, to verify that the re-run did not change the counts
after = {d: raw_state(d) for d in DATASETS}

rerun_rows = []
for d, (_, raw_file, _) in DATASETS.items():
    b, a = before[d], after[d]
    rerun_rows.append([d, b["folder"], a["folder"], ", ".join(a["files"]), b["rows"], a["rows"],
                       b["manifest_rows"], a["manifest_rows"], b["extracted_at"], a["extracted_at"]])
    check(f"{d} rerun: rows in the raw S3 file unchanged", b["rows"], a["rows"])
    check(f"{d} rerun: manifest row_count unchanged", b["manifest_rows"], a["manifest_rows"])
    check(f"{d} rerun: folder holds only the data file and manifest",
          ", ".join(sorted([raw_file, "manifest.json"])), ", ".join(a["files"]))

#get null keys, duplicates and null join keys in each silver table and in gold.neighbourhood_summary
listing_ids = L.select(F.col("id").alias("listing_id"))


def nulls(df, cols):
    return df.filter(" or ".join(f"{c} is null" for c in cols)).count()


def dupes(df, cols):
    return df.count() - df.dropDuplicates(cols).count()


def not_normalized(df, c):
    k = F.col(c)
    return df.filter(k.isNotNull() & (k != F.upper(F.trim(F.regexp_replace(k, r"\s+", " "))))).count()


def orphans(df):
    return df.join(listing_ids, "listing_id", "left_anti").count()


# table, key, join key, check key normalization, child table of silver.listings
KEYS = [
    ("silver.listings", ["id"], ["neighbourhood_key"], True, False),
    ("silver.listing_price_items", ["listing_id", "line_number"], ["listing_id"], False, True),
    ("silver.listing_amenities", ["listing_id", "amenity"], ["listing_id"], False, True),
    ("silver.crime", ["incident_number"], ["lat", "lon"], False, False),
    ("silver.neighbourhoods", ["neighbourhood_key"], ["neighbourhood_key"], True, False),
    ("gold.neighbourhood_summary", ["neighbourhood_key"], ["neighbourhood_key"], True, False),
]
# Duplicates are counted on the columns the cleaning jobs drop them on. raw_to_silver.py drops crime
# rows that repeat another row in every column: one incident_number can have several rows (one per
# offense), so a repeated incident_number is not a duplicate. Those are counted in the "crime
# incident numbers" section below instead of failing a check.
WHOLE_ROW_DUPLICATES = {"silver.crime"}
key_rows = []
for table, key, jk, normalized, child in KEYS:
    df = spark.table(table)
    whole_row = table in WHOLE_ROW_DUPLICATES
    null_key = nulls(df, key)
    dup = dupes(df, df.columns if whole_row else key)
    null_jk = nulls(df, jk)
    bad = not_normalized(df, jk[0]) if normalized else "-"
    orph = orphans(df) if child else "-"
    key_rows.append([table, ", ".join(key), "every column" if whole_row else ", ".join(key), ", ".join(jk),
                     table_rows[table], null_key, dup, null_jk, bad, orph])
    check(f"{table}: null key", 0, null_key)
    check(f"{table}: duplicate rows (every column)" if whole_row else f"{table}: duplicate keys", 0, dup)
    # crime with no coordinates is expected, it gets counted in the join section instead
    if table != "silver.crime":
        check(f"{table}: null join key", 0, null_jk)
    if normalized:
        check(f"{table}: join keys not normalized", 0, bad)
    if child:
        check(f"{table}: listing_id not in silver.listings", 0, orph)

#table with dataset, stage, counts for each dataset and stage
stage_rows = []
for d, (data_file, raw_file, source) in DATASETS.items():
    b = before[d]
    stage_rows += [
        [d, "1 file", f"data/{data_file}", in_files[d]],
        [d, "2 source", source, in_source[d]],
        [d, "3 raw (S3 file)", f"s3://{BUCKET}/{b['folder']}/{raw_file}", b["rows"]],
        [d, "3 raw (manifest)", f"s3://{BUCKET}/{b['folder']}/manifest.json", b["manifest_rows"]],
    ]
    check(f"{d}: source rows = rows in data/{data_file}", in_files[d], in_source[d])
    check(f"{d}: raw S3 file rows = source rows", in_source[d], b["rows"])
    check(f"{d}: manifest row_count = rows in the raw S3 file", b["rows"], b["manifest_rows"])
    check(f"{d}: manifest source_row_count = source rows", in_source[d], b["manifest_source_rows"])
stage_rows += [
    ["listings", "4 silver", "silver.listings", table_rows["silver.listings"]],
    ["listings", "4 silver", "silver.listing_price_items", table_rows["silver.listing_price_items"]],
    ["listings", "4 silver", "silver.listing_amenities", table_rows["silver.listing_amenities"]],
    ["crime", "4 silver", "silver.crime", table_rows["silver.crime"]],
    ["neighbourhoods", "4 silver", "silver.neighbourhoods", table_rows["silver.neighbourhoods"]],
    ["all three", "5 gold", "gold.neighbourhood_summary", table_rows["gold.neighbourhood_summary"]],
    ["listings", "5 gold", "sum(n_listings) in gold.neighbourhood_summary", gold_listings],
]
check("silver.listings rows = distinct listing ids in the raw file", raw_listing_ids, table_rows["silver.listings"])
check("silver.neighbourhoods rows = raw neighbourhoods rows", before["neighbourhoods"]["rows"], table_rows["silver.neighbourhoods"])
check("gold rows = silver.neighbourhoods rows", table_rows["silver.neighbourhoods"], table_rows["gold.neighbourhood_summary"])
add_section("row counts at each stage", ["dataset", "stage", "location", "rows"], stage_rows)
add_section("rerun of source -> s3",
            ["dataset", "folder before", "folder after", "files after", "rows before", "rows after",
             "manifest before", "manifest after", "extracted_at before", "extracted_at after"], rerun_rows)

#table with null keys, duplicates and null join keys for each silver and gold table
add_section("keys in silver and gold",
            ["table", "key", "duplicate on", "join key", "rows", "null key", "duplicates",
             "null join key", "join key not normalized", "no parent listing"], key_rows)

#how often an incident_number repeats in silver.crime (reported, not checked: see WHOLE_ROW_DUPLICATES)
incident_counts = C.groupBy("incident_number").count()
add_section("crime incident numbers (information, not a check)",
            ["silver.crime rows", "distinct incident_number", "incident numbers on more than one row"],
            [[table_rows["silver.crime"], incident_counts.count(), incident_counts.filter("count > 1").count()]])

#get list of all tables in glue, with databse and table name
glue = boto3.client("glue")
glue_rows = []
for db in glue.get_databases()["DatabaseList"]:
    for t in glue.get_tables(DatabaseName=db["Name"])["TableList"]:
        glue_rows.append([db["Name"], t["Name"], t.get("TableType", ""),
                          t.get("Parameters", {}).get("table_type", "")])
glue_rows.sort()
add_section("tables in glue", ["database", "table", "table type", "format"], glue_rows)
in_glue = {f"{db}.{t}" for db, t, _, _ in glue_rows}
for t in SILVER + GOLD:
    check(f"glue has {t}", True, t in in_glue)

#get list of saved queries in athena, with name and description
athena = boto3.client("athena")
saved = []
for qid in athena.list_named_queries()["NamedQueryIds"]:
    q = athena.get_named_query(NamedQueryId=qid)["NamedQuery"]
    saved.append([q["Name"], q.get("Database", ""), q.get("Description", "")])
saved.sort()
add_section("athena saved queries", ["name", "database", "description"], saved)

saved_names = {name for name, _, _ in saved}
result_rows = []
for path in sorted(SQL_DIR.glob("*.sql")):
    out = SQL_DIR / "results" / f"{path.stem}.txt"
    lines = len(out.read_text().splitlines()) if out.exists() else 0
    result_rows.append([f"sql/{path.name}", f"sql/results/{out.name}", out.exists(), lines])
    check(f"athena saved query {path.stem} exists", True, path.stem in saved_names)
    check(f"sql/results/{out.name} has a header and at least one row", True, lines >= 2)
add_section("athena query result files", ["query", "result file", "exists", "lines"], result_rows)

#get rows that wont join to curated table
"""
Most can be done in sql, some need spark
for listings: listings with no neighbourhood_key, listings with neighbourhood_key that does not match a neighbourhood_key in silver.neighbourhoods
for crime: crime with no location, crime with location that does not match a neighbourhood_key in silver.neighbourhoods, crime with neighbourhood thats not in listings
for neighbourhoods: neighbourhoods with no listings, neighbourhoods with no crime
"""
# same point in polygon matching as silver_to_gold.py
polys = [(r["neighbourhood_key"], shape(json.loads(r["geometry_json"]))) for r in N.collect()]
bc = spark.sparkContext.broadcast(polys)


@udf("string")
def locate(x, y):
    if x is None or y is None:
        return None
    pt = Point(x, y)
    return next((k for k, g in bc.value if g.contains(pt)), None)


CL = C.withColumn("neighbourhood_key", locate("lon", "lat")).cache()
unmatched_listings = L.join(N, "neighbourhood_key", "left_anti").count()
nb_no_listings = N.join(L, "neighbourhood_key", "left_anti")
join_rows = [
    ["listings", "null neighbourhood_key", L.filter("neighbourhood_key is null").count()],
    ["listings", "neighbourhood_key not in silver.neighbourhoods", unmatched_listings],
    ["crime", "no usable coordinates", CL.filter("lat is null or lon is null").count()],
    ["crime", "coordinates outside every neighbourhood polygon",
     CL.filter("lat is not null and lon is not null and neighbourhood_key is null").count()],
    ["crime", "inside a neighbourhood with no listings",
     CL.join(nb_no_listings.select("neighbourhood_key"), "neighbourhood_key").count()],
    ["neighbourhoods", "no listings (" + ", ".join(r["neighbourhood"] for r in nb_no_listings.collect()) + ")",
     nb_no_listings.count()],
    ["neighbourhoods", "no crime", N.join(CL, "neighbourhood_key", "left_anti").count()],
]
add_section("rows that wont join to gold.neighbourhood_summary", ["dataset", "reason", "rows"], join_rows)
check("listings: neighbourhood_key not in silver.neighbourhoods", 0, unmatched_listings)
check("gold sum(n_listings) = silver.listings rows minus unmatched listings",
      table_rows["silver.listings"] - unmatched_listings, gold_listings)

# column types of the silver and gold tables
type_rows = [[t, f.name, f.dataType.simpleString()] for t in SILVER + GOLD for f in spark.table(t).schema.fields]
add_section("column types", ["table", "column", "type"], type_rows)

# write everything to one file, checks first
failed = sum(c[3] == "FAIL" for c in checks)
lines = [f"Pipeline verification, run {datetime.now(timezone.utc):%Y-%m-%d %H:%M} UTC", "",
         f"===== checks: {len(checks) - failed} passed, {failed} failed =====",
         as_table([["check", "expected", "actual", "result"]] + checks), ""]
for title, rows in sections:
    lines += [f"===== {title} =====", as_table(rows), ""]
report = "\n".join(lines)
OUT_FILE.parent.mkdir(parents=True, exist_ok=True)
OUT_FILE.write_text(report)
print(report)

spark.stop()
sys.exit(1 if failed else 0)
