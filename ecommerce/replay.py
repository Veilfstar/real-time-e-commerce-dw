"""Resumable import of original Olist records into MySQL with atomic replay evidence."""
import argparse
import hashlib
import json
import os
import re
from collections import Counter, defaultdict
from contextlib import suppress
from datetime import datetime, timezone
from itertools import count as chunks, islice
from pathlib import Path

from .source import DATASETS, TABLES, columns, mysql_ddl, records

DIMENSIONS = ("customers", "category_translation", "products", "sellers")
FACTS = ("orders", "order_items")
PROGRESS_DDL = """
CREATE TABLE IF NOT EXISTS replay_progress (
    run_id VARCHAR(64) NOT NULL, unit VARCHAR(64) NOT NULL, input_sha256 CHAR(64) NOT NULL,
    committed_units BIGINT NOT NULL DEFAULT 0, records_written BIGINT NOT NULL DEFAULT 0,
    updated_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    PRIMARY KEY (run_id, unit)
) ENGINE=InnoDB
"""
EVENT_DDL = """
CREATE TABLE IF NOT EXISTS replay_event (
    event_id CHAR(64) NOT NULL PRIMARY KEY,
    run_id VARCHAR(64) NOT NULL, scenario_id VARCHAR(64) NOT NULL,
    source_table VARCHAR(64) NOT NULL, source_record BIGINT NOT NULL,
    source_key JSON NOT NULL, operation VARCHAR(12) NOT NULL,
    replay_time TIMESTAMP(6) NOT NULL, provenance VARCHAR(32) NOT NULL
) ENGINE=InnoDB
"""
MARKER_DDL = """
CREATE TABLE IF NOT EXISTS replay_commit_marker (
    run_id VARCHAR(64) NOT NULL, unit VARCHAR(64) NOT NULL, committed_units BIGINT NOT NULL,
    records_written BIGINT NOT NULL, marker_time TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (run_id, unit, committed_units)
) ENGINE=InnoDB
"""
LIFECYCLE_DDL = """
CREATE TABLE IF NOT EXISTS replay_lifecycle_event (
    event_id CHAR(64) NOT NULL PRIMARY KEY,
    milestone VARCHAR(16) NOT NULL, source_business_time DATETIME NOT NULL,
    FOREIGN KEY (event_id) REFERENCES replay_event(event_id)
) ENGINE=InnoDB
"""


def connect(read_timeout=45):
    import pymysql

    return pymysql.connect(
        host=os.getenv("MYSQL_HOST", "127.0.0.1"), port=int(os.getenv("MYSQL_PORT", "3306")),
        user=os.environ["REPLAY_USER"], password=os.environ["REPLAY_PASSWORD"],
        database=os.environ["MYSQL_DATABASE"], charset="utf8mb4", autocommit=False,
        init_command="SET time_zone = '+00:00'", read_timeout=read_timeout, write_timeout=45,
    )


def init(connection):
    with connection.cursor() as cursor:
        for name in TABLES:
            cursor.execute(mysql_ddl(name))
        statements = (PROGRESS_DDL, EVENT_DDL, MARKER_DDL)
        if os.environ["MYSQL_DATABASE"].endswith("_scenario"):
            statements += (LIFECYCLE_DDL,)
        for statement in statements:
            cursor.execute(statement)
    connection.commit()


def upsert_sql(table):
    names = ", ".join(f"`{field}`" for field in columns(table))
    values = ", ".join(["%s"] * len(columns(table)))
    mutable = [field for field in columns(table) if field not in TABLES[table]["key"]]
    updates = ", ".join(f"`{field}`=VALUES(`{field}`)" for field in mutable)
    return f"INSERT INTO `{table}` ({names}) VALUES ({values}) ON DUPLICATE KEY UPDATE {updates}"


def units(name, directory):
    if name != "trade":
        yield from ([(name, index, row)] for index, row in records(name, directory))
        return
    items = defaultdict(list)
    for index, row in records("order_items", directory):
        items[row["order_id"]].append(("order_items", index, row))
    orders = sorted(records("orders", directory),
                    key=lambda entry: (entry[1]["order_purchase_timestamp"], entry[1]["order_id"]))
    for index, row in orders:
        yield [("orders", index, row), *items.pop(row["order_id"], [])]
    if items:
        raise ValueError(f"{len(items)} source orders are missing for the item replay")


def lifecycle(directory, skipped):
    events = []
    for ordinal, row in records("orders", directory):
        if row["order_status"] != "delivered":
            skipped["non_delivered_final_status"] += 1
            continue
        timeline = (
            ("created", "order_purchase_timestamp"),
            ("approved", "order_approved_at"),
            ("shipped", "order_delivered_carrier_date"),
            ("delivered", "order_delivered_customer_date"),
        )
        times = [row[field] for _, field in timeline]
        if any(value is None for value in times) or times != sorted(times):
            skipped["missing_or_inverted_milestones"] += 1
            continue
        for step, (status, field) in enumerate(timeline):
            snapshot = {**row, "order_status": status, "_replay_step": step, "_milestone_time": row[field]}
            snapshot.update({remaining: None for _, remaining in timeline[step + 1:]})
            events.append((row[field], step, ordinal, snapshot))
    for _, _, ordinal, row in sorted(events, key=lambda event: event[:3]):
        yield [("orders", ordinal, row)]


def write_unit(connection, name, run_id, scenario, directory, chunk_size, max_chunks=None):
    from pymysql import MySQLError

    reconstruct = name == "lifecycle"
    if reconstruct and (not os.environ["MYSQL_DATABASE"].endswith("_scenario") or scenario == "olist_original"):
        raise ValueError("Lifecycle reconstruction requires an isolated scenario")
    source_tables = FACTS if name == "trade" else ("orders",) if reconstruct else (name,)
    provenance = "olist_reconstructed" if reconstruct else "olist_source"
    format_version = "lifecycle-v2" if reconstruct else "original-v1"
    signature = hashlib.sha256((format_version + ":" + scenario + ":" +
                                ":".join(TABLES[table]["sha256"] for table in source_tables)).encode()).hexdigest()
    skipped = Counter()
    stream = iter(lifecycle(directory, skipped) if reconstruct else units(name, directory))
    statements = {table: upsert_sql(table) for table in source_tables}
    with connection.cursor() as cursor:
        cursor.execute("""INSERT INTO replay_progress (run_id, unit, input_sha256)
                          VALUES (%s,%s,%s) ON DUPLICATE KEY UPDATE run_id=run_id""",
                       (run_id, name, signature))
        connection.commit()
        position = 0
        for _ in range(max_chunks) if max_chunks is not None else chunks():
            try:
                cursor.execute("""SELECT input_sha256, committed_units, records_written FROM replay_progress
                                  WHERE run_id=%s AND unit=%s FOR UPDATE""", (run_id, name))
                old_signature, committed, count = cursor.fetchone()
                if old_signature != signature:
                    raise ValueError("Run ID is bound to another input or scenario")
                for _ in islice(stream, committed - position):
                    position += 1
                if position != committed:
                    raise ValueError("Stored checkpoint is past end of input")
                chunk = list(islice(stream, chunk_size))
                if not chunk:
                    connection.commit()
                    return {"unit": name, "committed_units": committed, "records_written": count,
                            "complete": True, "skipped": dict(skipped)}
                values = defaultdict(list)
                events = []
                milestones = []
                now = datetime.now(timezone.utc).replace(tzinfo=None)
                for group in chunk:
                    for table, ordinal, row in group:
                        values[table].append(tuple(row[field] for field in columns(table)))
                        key = json.dumps([row[field] for field in TABLES[table]["key"]], ensure_ascii=False)
                        step = row.get("_replay_step", "")
                        event_key = f"{run_id}:{table}:{ordinal}" + (f":{step}" if reconstruct else "")
                        token = hashlib.sha256(event_key.encode()).hexdigest()
                        operation = ("INSERT" if step == 0 else "UPDATE") if reconstruct else "UPSERT"
                        events.append((token, run_id, scenario, table, ordinal, key, operation, now, provenance))
                        if reconstruct:
                            milestones.append((token, row["order_status"], row["_milestone_time"]))
                for table, rows in values.items():
                    cursor.executemany(statements[table], rows)
                cursor.executemany("""INSERT INTO replay_event
                    (event_id,run_id,scenario_id,source_table,source_record,source_key,operation,replay_time,provenance)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)""", events)
                if milestones:
                    cursor.executemany("""INSERT INTO replay_lifecycle_event
                        (event_id,milestone,source_business_time) VALUES (%s,%s,%s)""", milestones)
                position += len(chunk)
                count += len(events)
                cursor.execute("""UPDATE replay_progress SET committed_units=%s,records_written=%s
                                  WHERE run_id=%s AND unit=%s""", (position, count, run_id, name))
                cursor.execute("""INSERT INTO replay_commit_marker (run_id,unit,committed_units,records_written)
                                  VALUES (%s,%s,%s,%s)""", (run_id, name, position, count))
                connection.commit()
            except BaseException:
                with suppress(MySQLError):
                    connection.rollback()
                raise
    return {"unit": name, "committed_units": position, "records_written": count,
            "complete": False, "skipped": dict(skipped)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=("init", "dimensions", "trade", "B", "C", "lifecycle"))
    parser.add_argument("--run-id")
    parser.add_argument("--scenario", default="olist_original")
    parser.add_argument("--datasets", type=Path, default=DATASETS)
    parser.add_argument("--chunk-size", type=int, default=500)
    parser.add_argument("--max-chunks", type=int)
    args = parser.parse_args()
    if args.phase != "init" and not re.fullmatch(r"[a-zA-Z0-9_.-]{1,64}", args.run_id or ""):
        parser.error("--run-id must use 1–64 letters, digits, dots, underscores or dashes")
    if not re.fullmatch(r"[a-zA-Z0-9_.-]{1,64}", args.scenario):
        parser.error("invalid scenario")
    if args.chunk_size < 1 or (args.max_chunks is not None and args.max_chunks < 1):
        parser.error("chunk limits must be positive")
    sandbox = os.environ["MYSQL_DATABASE"].endswith("_scenario")
    if args.phase == "lifecycle" and (not sandbox or args.scenario == "olist_original"):
        parser.error("lifecycle requires a dedicated *_scenario database and an explicit scenario")
    if sandbox and args.phase in ("trade", "B", "C"):
        parser.error("original fact loads require an original-data namespace")
    with connect() as connection:
        if args.phase == "init":
            init(connection)
            return
        names = {"dimensions": DIMENSIONS, "trade": ("trade",), "B": ("order_payments",),
                 "C": ("reviews", "geolocation"), "lifecycle": ("lifecycle",)}[args.phase]
        for name in names:
            print(json.dumps(write_unit(connection, name, args.run_id, args.scenario, args.datasets,
                                        args.chunk_size, args.max_chunks)), flush=True)


if __name__ == "__main__":
    main()
