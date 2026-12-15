"""Step 3: copy each source dataset, unchanged, into S3 (the bronze layer).

    spark-submit /home/iceberg/jobs/db_to_s3.py

Writes s3://boston/raw/<dataset>/<date>/ with the data file (Parquet for the
Postgres tables, JSON for the neighbourhoods) and a manifest.json. Running it
twice on the same day overwrites the same files.
"""

import json
from datetime import date, datetime, timezone

import boto3
import pymongo
from pyspark.sql import SparkSession

DB_INSTANCE = "airbnb-db"
DB_NAME = "airbnb"
# Read-only Postgres login made by loadgen/bootstrap.sql: it can SELECT and nothing else,
# so the extract cannot change the source tables.
ETL_USER = "etluser"
ETL_PASSWORD = "etlpassword"
# Master login. DocumentDB has no read-only user, so the neighbourhoods extract uses it.
MASTER_USER = "postgresuser"
MASTER_PASSWORD = "postgrespw"
DOC_INSTANCE = "crime-docdb"
BUCKET = "boston"
TODAY = date.today().isoformat()

s3 = boto3.client("s3")


def jdbc_url():
    endpoint = boto3.client("rds").describe_db_instances(DBInstanceIdentifier=DB_INSTANCE)["DBInstances"][0]["Endpoint"]
    return f"jdbc:postgresql://{endpoint['Address']}:{endpoint['Port']}/{DB_NAME}"


def save(dataset, filename, body, row_count, source_count, source_system):
    """Check the counts match, then upload the file and its manifest."""
    if row_count != source_count:
        raise RuntimeError(f"{dataset}: extracted {row_count} rows, but the source has {source_count}")
    folder = f"raw/{dataset}/{TODAY}"
    s3.put_object(Bucket=BUCKET, Key=f"{folder}/{filename}", Body=body)
    manifest = {
        "dataset": dataset,
        "source_system": source_system,
        "extracted_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "files": [filename],
        "row_count": row_count,
        "source_row_count": source_count,
    }
    s3.put_object(Bucket=BUCKET, Key=f"{folder}/manifest.json", Body=json.dumps(manifest, indent=2))
    print(f"s3://{BUCKET}/{folder}/{filename}: {row_count} rows")


def extract_table(spark, url, table):
    """RDS Postgres -> S3: every row of the table as Parquet, read as the read-only etluser."""
    def read(query):
        return (
            spark.read.format("jdbc")
            .option("driver", "org.postgresql.Driver")
            .option("url", url)
            .option("query", query)
            .option("user", ETL_USER)
            .option("password", ETL_PASSWORD)
            .load()
        )

    df = read(f"SELECT * FROM {table}").toPandas()
    source_count = read(f"SELECT count(*) AS n FROM {table}").first()["n"]
    save(table, f"{table}.parquet", df.to_parquet(index=False), len(df), source_count,
         f"RDS Postgres {DB_INSTANCE} / {DB_NAME}.{table}")


def extract_neighbourhoods():
    """DocumentDB -> S3: every document as a JSON list."""
    cluster = boto3.client("docdb").describe_db_clusters(DBClusterIdentifier=DOC_INSTANCE)["DBClusters"][0]
    client = pymongo.MongoClient(host="floci-aws-docdb-crime-docdb", port=cluster["Port"],
                                 username=MASTER_USER, password=MASTER_PASSWORD)
    collection = client[DB_NAME]["neighbourhoods"]
    docs = list(collection.find({}, {"_id": 0}))   # leave out Mongo's _id
    save("neighbourhoods", "neighbourhoods.json", json.dumps(docs), len(docs),
         collection.count_documents({}), f"DocumentDB {DOC_INSTANCE} / {DB_NAME}.neighbourhoods")


def main():
    spark = SparkSession.builder.appName("db-to-s3").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    try:
        s3.head_bucket(Bucket=BUCKET)
    except s3.exceptions.ClientError:
        s3.create_bucket(Bucket=BUCKET)

    url = jdbc_url()
    for table in ["listings", "crime"]:
        extract_table(spark, url, table)
    extract_neighbourhoods()

    spark.stop()


if __name__ == "__main__":
    main()
