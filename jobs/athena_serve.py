import os
import time
from pathlib import Path

import boto3

DB = "gold"
RESULTS_BUCKET = "s3://athena-results/"
SQL_DIR = Path(__file__).resolve().parent / "sql"
OUT_DIR = SQL_DIR / "results"

endpoint = os.environ.get("AWS_ENDPOINT_URL", "http://floci:4566")
athena = boto3.client("athena", endpoint_url=endpoint)
s3 = boto3.client("s3", endpoint_url=endpoint)

if "named-queries" not in [b["Name"] for b in s3.list_buckets()["Buckets"]]:
    s3.create_bucket(Bucket="named-queries")


def delete_existing(name):
    for qid in athena.list_named_queries()["NamedQueryIds"]:
        if athena.get_named_query(NamedQueryId=qid)["NamedQuery"]["Name"] == name:
            athena.delete_named_query(NamedQueryId=qid)


def run_query(sql):
    qid = athena.start_query_execution(
        QueryString=sql,
        QueryExecutionContext={"Database": DB},
        ResultConfiguration={"OutputLocation": RESULTS_BUCKET},
    )["QueryExecutionId"]
    status = athena.get_query_execution(QueryExecutionId=qid)["QueryExecution"]["Status"]
    while status["State"] in ("QUEUED", "RUNNING"):
        time.sleep(1)
        status = athena.get_query_execution(QueryExecutionId=qid)["QueryExecution"]["Status"]
    assert status["State"] == "SUCCEEDED", f'{status["State"]}: {status.get("StateChangeReason", "")}'
    rows = athena.get_query_results(QueryExecutionId=qid)["ResultSet"]["Rows"]
    return [[c.get("VarCharValue", "") for c in r["Data"]] for r in rows]


def as_table(rows):
    widths = [max(len(r[i]) for r in rows) for i in range(len(rows[0]))]
    return "\n".join("  ".join(v.ljust(w) for v, w in zip(r, widths)) for r in rows)


OUT_DIR.mkdir(parents=True, exist_ok=True)

for path in sorted(SQL_DIR.glob("*.sql")):
    name = path.stem
    sql = path.read_text().strip().rstrip(";")
    assert sql, f"{path.name} is empty"

    delete_existing(name)
    athena.create_named_query(
        Name=name,
        Description=sql.splitlines()[0].lstrip("- ").strip() or name,
        Database=DB,
        QueryString=sql,
    )
    print(f"[athena] saved query: {name}")

    table = as_table(run_query(sql))
    (OUT_DIR / f"{name}.txt").write_text(table + "\n")
    print(f"[athena] {name}: ok -> sql/results/{name}.txt")
    print(table)

print("[athena] saved queries now registered:")
for qid in athena.list_named_queries()["NamedQueryIds"]:
    print("  ", athena.get_named_query(NamedQueryId=qid)["NamedQuery"]["Name"])