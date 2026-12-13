"""Create the project's source systems on Floci and load the raw data into them.

- data/: listings.csv, crime.csv, neighbourhoods.geojson. Any file that is
  missing is downloaded once (listings comes as .gz and is unzipped).
- Amazon RDS for PostgreSQL instance `airbnb-db`, database `airbnb`: the
  listings and crime tables, plus a read-only `etluser` login.
- Amazon DocumentDB cluster `crime-docdb`: database `airbnb`, collection
  `neighbourhoods`, one document per GeoJSON feature.

Safe to rerun: files that exist are not downloaded again, and tables or
collections that already have data are not loaded again.
"""

import csv
import gzip
import json
import os
import shutil
import time
from pathlib import Path

import boto3
import psycopg
import pymongo
import requests
from botocore.exceptions import ClientError

DB_INSTANCE = "airbnb-db"
DB_NAME = "airbnb"
MASTER_USER = "postgresuser"
MASTER_PASSWORD = "postgrespw"
DOC_INSTANCE = "crime-docdb"

DATA_DIR = Path(os.environ.get("DATA_DIR", "/app/data"))
LISTINGS_URL = "https://data.insideairbnb.com/united-states/ma/boston/2026-09-19/data/listings.csv.gz"
NEIGHBOURHOODS_URL = "https://data.insideairbnb.com/united-states/ma/boston/2026-09-19/visualisations/neighbourhoods.geojson"
CRIME_URL = "https://data.boston.gov/datastore/dump/b973d8cb-eeb2-4e7e-99da-c92938efc9c0?bom=True"


def log(message):
    print(f"[loadgen] {message}")


def download(url, path):
    """Download url to path, unless the file is already there."""
    if path.exists():
        log(f"{path.name} already present")
        return
    log(f"downloading {path.name}")
    with requests.get(url, stream=True, timeout=300) as response:
        response.raise_for_status()
        with open(path, "wb") as f:
            for chunk in response.iter_content(chunk_size=1024 * 1024):
                f.write(chunk)


def download_crime(path):
    if path.exists():
        log(f"{path.name} already present")
        return
    raw = DATA_DIR / "crime_raw.csv"
    download(CRIME_URL, raw)
    with open(raw, encoding="utf-8-sig", newline="") as src, open(path, "w", encoding="utf-8", newline="") as dst:
        writer = csv.writer(dst)
        for row in csv.reader(src):
            writer.writerow(row[1:])
    raw.unlink()
    log(f"wrote {path.name} without the _id column")


def ensure_data_files():
    """Make sure data/ has listings.csv, crime.csv and neighbourhoods.geojson."""
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    download_crime(DATA_DIR / "crime.csv")
    download(NEIGHBOURHOODS_URL, DATA_DIR / "neighbourhoods.geojson")

    listings = DATA_DIR / "listings.csv"
    if listings.exists():
        log("listings.csv already present")
        return
    gz = DATA_DIR / "listings.csv.gz"
    download(LISTINGS_URL, gz)
    with gzip.open(gz, "rb") as src, open(listings, "wb") as dst:
        shutil.copyfileobj(src, dst)
    gz.unlink()
    log("unzipped listings.csv")


def ensure_pg_rds_instance():
    """Create the RDS instance if needed and return its endpoint once it is available."""
    rds = boto3.client("rds")
    try:
        rds.create_db_instance(
            DBInstanceIdentifier=DB_INSTANCE,
            Engine="postgres",
            DBInstanceClass="db.t3.micro",
            AllocatedStorage=20,
            DBName=DB_NAME,
            MasterUsername=MASTER_USER,
            MasterUserPassword=MASTER_PASSWORD,
        )
        log(f"creating RDS instance {DB_INSTANCE}")
    except ClientError as e:
        if e.response["Error"]["Code"] not in ("DBInstanceAlreadyExists", "DBInstanceAlreadyExistsFault"):
            raise
        log(f"RDS instance {DB_INSTANCE} exists")

    while True:
        db = rds.describe_db_instances(DBInstanceIdentifier=DB_INSTANCE)["DBInstances"][0]
        if db["DBInstanceStatus"] == "available":
            endpoint = db["Endpoint"]
            log(f"RDS instance available at {endpoint['Address']}:{endpoint['Port']}")
            return endpoint
        time.sleep(2)


def connect(endpoint):
    """Connect as the master user, waiting for Postgres inside the instance to accept connections."""
    deadline = time.monotonic() + 120
    while True:
        try:
            return psycopg.connect(
                host=endpoint["Address"],
                port=endpoint["Port"],
                dbname=DB_NAME,
                user=MASTER_USER,
                password=MASTER_PASSWORD,
                autocommit=True,
            )
        except psycopg.OperationalError:
            if time.monotonic() > deadline:
                raise
            time.sleep(2)


def count_rows(cur, table):
    cur.execute(f"SELECT count(*) FROM {table}")
    return cur.fetchone()[0]


def load_csv(cur, table, path):
    """COPY a CSV file into an empty table. Skip the table if it already has rows."""
    if count_rows(cur, table) > 0:
        log(f"{table} already loaded")
        return
    # newline="" keeps line breaks inside fields exactly as they are (\r\n stays \r\n).
    with open(path, encoding="utf-8", newline="") as f:
        with cur.copy(f"COPY {table} FROM STDIN (FORMAT csv, HEADER true)") as copy:
            while chunk := f.read(1024 * 1024):
                copy.write(chunk)
    log(f"loaded {path.name} into {table}")


def populate_postgres(conn):
    with conn.cursor() as cur:
        cur.execute(Path(__file__).with_name("bootstrap.sql").read_text())
        load_csv(cur, "listings", DATA_DIR / "listings.csv")
        load_csv(cur, "crime", DATA_DIR / "crime.csv")
        log(f"baseline: listings = {count_rows(cur, 'listings')} rows")
        log(f"baseline: crime = {count_rows(cur, 'crime')} rows")


def ensure_docdb_cluster():
    """Create the DocumentDB (MongoDB-compatible) cluster if needed and return it once available."""
    docdb = boto3.client("docdb")
    try:
        docdb.create_db_cluster(
            DBClusterIdentifier=DOC_INSTANCE,
            Engine="docdb",
            MasterUsername=MASTER_USER,
            MasterUserPassword=MASTER_PASSWORD,
        )
        log(f"creating DocumentDB cluster {DOC_INSTANCE}")
    except ClientError as e:
        if e.response["Error"]["Code"] not in ("DBClusterAlreadyExists", "DBClusterAlreadyExistsFault"):
            raise
        log(f"DocumentDB cluster {DOC_INSTANCE} exists")

    while True:
        cluster = docdb.describe_db_clusters(DBClusterIdentifier=DOC_INSTANCE)["DBClusters"][0]
        if cluster["Status"] == "available":
            # Unlike RDS, DocumentDB gives the host as a plain string and the port separately.
            log(f"DocumentDB cluster available at {cluster['Endpoint']}:{cluster['Port']}")
            return cluster
        time.sleep(2)


def connect_mongo(cluster):
    """Connect as the master user, waiting for the cluster to answer a ping."""
    client = pymongo.MongoClient(
        host=f"floci-aws-docdb-{DOC_INSTANCE}",
        port=cluster["Port"],
        username=MASTER_USER,
        password=MASTER_PASSWORD,
    )
    deadline = time.monotonic() + 120
    while True:
        try:
            client.admin.command("ping")
            return client
        except pymongo.errors.PyMongoError:
            if time.monotonic() > deadline:
                raise
            time.sleep(2)


def populate_mongo(client):
    """Insert each GeoJSON feature as one document. Skip if the collection already has documents."""
    collection = client[DB_NAME]["neighbourhoods"]
    if collection.count_documents({}) > 0:
        log("neighbourhoods already loaded")
    else:
        geojson = json.loads((DATA_DIR / "neighbourhoods.geojson").read_text(encoding="utf-8"))
        collection.insert_many(geojson["features"])
        log("loaded neighbourhoods.geojson into neighbourhoods")
    log(f"baseline: neighbourhoods = {collection.count_documents({})} documents")


def main():
    ensure_data_files()

    endpoint = ensure_pg_rds_instance()
    with connect(endpoint) as conn:
        populate_postgres(conn)

    cluster = ensure_docdb_cluster()
    with connect_mongo(cluster) as client:
        populate_mongo(client)

    log("done")


if __name__ == "__main__":
    main()