"""Verify native Doris serving-table snapshots in a separate database."""
import argparse
import hashlib
import json
import os
import re
import time
from urllib.parse import urlsplit

from .compatibility import admin
from .model import MODELS
from .warehouse import identifier, literal


def wait_job(cursor, database, label, command):
    deadline = time.monotonic() + 300
    while time.monotonic() < deadline:
        cursor.execute(f"SHOW {command} FROM {database}")
        columns = [column[0] for column in cursor.description]
        row = next((dict(zip(columns, row, strict=True)) for row in cursor.fetchall() if label in row), None)
        if row and row["State"] == "FINISHED":
            return row["JobId"]
        if row and row["State"] in {"CANCELLED", "CANCELED"}:
            raise RuntimeError(f"Doris {command} cancelled: {row.get('Status', '')}")
        time.sleep(3)
    raise TimeoutError(f"Doris {command} is still pending for {label}")


def fingerprints(cursor, database, tables):
    result = {}
    for table, key in tables.items():
        cursor.execute(f"SELECT * FROM {database}.{table} ORDER BY {', '.join(key)}")
        rows = cursor.fetchall()
        data = json.dumps(rows, ensure_ascii=False, default=str, separators=(",", ":")).encode()
        result[table] = {"rows": len(rows), "sha256": hashlib.sha256(data).hexdigest()}
    return result


def rehearse(name, destination):
    source = identifier(os.environ["DORIS_DATABASE"])
    destination = identifier(destination)
    if not source.endswith("_test") or not destination.endswith("_restore"):
        raise ValueError("Use a test serving database and a new _restore target")
    if not re.fullmatch(r"[a-z][a-z0-9_]{1,24}", name):
        raise ValueError("Use a short lowercase backup identity")
    root = urlsplit(os.environ["PAIMON_WAREHOUSE"])
    if root.scheme != "hdfs" or not root.netloc:
        raise ValueError("The test requires the configured HDFS cluster")
    endpoint = f"hdfs://{root.netloc}"
    repository, label = f"repo_{name}", f"snapshot_{name}"
    path = f"{endpoint}/backfill/{repository}"
    with admin(os.environ["DORIS_HOST"], os.getenv("DORIS_PORT", "9030"), os.environ["DORIS_ADMIN_USER"],
               os.environ["DORIS_ADMIN_PASSWORD"]) as connection, connection.cursor() as cursor:
        cursor.execute(f"SHOW FULL TABLES FROM {source}")
        physical = {row[0] for row in cursor.fetchall() if row[1] == "BASE TABLE"}
        tables = {m.name: m.key for m in MODELS.values() if m.layer == "dws" and m.name in physical}
        if "ads_customer_rfm" in physical:
            tables["ads_customer_rfm"] = ("as_of_date", "customer_unique_id")
        if not tables:
            raise RuntimeError("No modeled serving tables were found")
        expected = fingerprints(cursor, source, tables)
        cursor.execute(f"CREATE DATABASE {destination}")
        cursor.execute(f"CREATE REPOSITORY {repository} WITH HDFS ON LOCATION {literal(path)} "
                       f"PROPERTIES ('fs.defaultFS'={literal(endpoint)}, 'hadoop.username'='flink')")
        selection = ", ".join(tables)
        cursor.execute(f"BACKUP SNAPSHOT {source}.{label} TO {repository} ON ({selection})")
        backup_job = wait_job(cursor, source, label, "BACKUP")
        cursor.execute(f"SHOW SNAPSHOT ON {repository} WHERE SNAPSHOT = {literal(label)}")
        columns = [column[0] for column in cursor.description]
        version = dict(zip(columns, cursor.fetchone(), strict=True))["Timestamp"]
        cursor.execute(f"RESTORE SNAPSHOT {destination}.{label} FROM {repository} ON ({selection}) "
                       f"PROPERTIES ('backup_timestamp'={literal(version)}, 'replication_num'='1')")
        restore_job = wait_job(cursor, destination, label, "RESTORE")
        restored = fingerprints(cursor, destination, tables)
        if restored != expected or fingerprints(cursor, source, tables) != expected:
            raise RuntimeError("Source or restored serving data differs across the backup boundary")
        return {"repository": path, "label": label, "timestamp": version, "backup_job": backup_job,
                "restore_job": restore_job, "restore_database": destination, "matched_tables": restored}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--name", required=True)
    parser.add_argument("--restore-database", required=True)
    args = parser.parse_args()
    print(json.dumps(rehearse(args.name, args.restore_database), indent=2))
