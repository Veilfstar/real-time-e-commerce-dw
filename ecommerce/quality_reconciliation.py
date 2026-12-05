"""Verify published trade aggregates, delivery freshness, and geography coverage."""
import os
import time
from datetime import datetime, timedelta, timezone
from decimal import Decimal

from . import boundaries, control, deploy, semantic, warehouse
from .flink import Flink
from .model import MODELS
from .replay import connect as replay_connection


ORDER_FACT = "dwd.dwd_trade_order"
ITEM_FACT = "dwd.dwd_trade_order_item"
DAY_ORDERS = "dws.dws_trade_order_1d"
DAY_AMOUNTS = "dws.dws_trade_amount_1d"
GEOGRAPHY = "dim.dim_geography"
REPLAY = "audit.replay_event"


def latest_snapshot(flink, session, asset):
    layer, table = asset.split(".")
    value = flink.sql(session, f"SELECT MAX(snapshot_id) FROM {layer}.`{table}$snapshots`")["rows"][0][0]
    return int(value) if value is not None else None


def pinned(asset, snapshots):
    value = snapshots.get(asset)
    if type(value) is not int or value < 1:
        raise boundaries.PendingBoundary(f"PENDING_BOUNDARY: no committed snapshot for {asset}")
    return f"{asset} /*+ OPTIONS('scan.snapshot-id' = '{value}') */"


def day_values(rows):
    return {str(day): tuple(Decimal(str(value)) for value in values) for day, *values in rows}


def diff_days(expected, actual):
    return sorted(day for day in expected.keys() | actual.keys() if expected.get(day) != actual.get(day))


def trade_checks(flink, session, snapshots, originals):
    database = warehouse.identifier(os.environ["DORIS_DATABASE"])
    compared = {}
    results = {}
    for fact, aggregate in ((ORDER_FACT, DAY_ORDERS), (ITEM_FACT, DAY_AMOUNTS)):
        model = MODELS[aggregate]
        expected = day_values(flink.sql(session, model.select.replace(fact, pinned(fact, snapshots)))["rows"])
        fields = ", ".join(model.columns)
        lake = day_values(flink.sql(session, f"SELECT {fields} FROM {pinned(aggregate, snapshots)}")["rows"])
        with semantic.connect() as doris, doris.cursor() as cursor:
            cursor.execute(f"SELECT {fields} FROM {database}.{model.name}")
            serving = day_values(tuple(tuple(row[field] for field in model.columns) for row in cursor.fetchall()))
        compared[aggregate] = (expected, lake, serving)
    if any(latest_snapshot(flink, session, ref) != snapshots[ref] for ref in (DAY_ORDERS, DAY_AMOUNTS)):
        raise boundaries.PendingBoundary("PENDING_BOUNDARY: trade aggregate snapshots changed during the Doris comparison")
    for rule_id, left, right in (("Q13", 0, 1), ("Q14", 1, 2)):
        tables = {}
        for asset, variants in compared.items():
            expected, actual = variants[left], variants[right]
            tables[asset] = {"checked_days": len(expected.keys() | actual.keys()),
                             "different_days": diff_days(expected, actual)}
        results[rule_id] = finding(
            rule_id, DAY_AMOUNTS, sum(row["checked_days"] for row in tables.values()),
            sum(len(row["different_days"]) for row in tables.values()),
            {"snapshots": {ref: snapshots[ref] for ref in (ORDER_FACT, ITEM_FACT, DAY_ORDERS, DAY_AMOUNTS)},
             "tables": tables})
    order_count = sum(row[0] for row in compared[DAY_ORDERS][0].values())
    item_amount = sum(row[0] for row in compared[DAY_AMOUNTS][0].values())
    line_count = sum(row[3] for row in compared[DAY_AMOUNTS][0].values())
    completeness = {"order_count": order_count == originals["ods_counts"].get("ods_trade_order"),
                    "item_line_count": line_count == originals["ods_counts"].get("ods_trade_order_item"),
                    "item_centavos": item_amount * 100 == originals["metrics"].get("item_centavos")}
    result = results["Q13"]
    result["evidence"]["original_ods_totals_matched"] = completeness
    result["checked"] += len(completeness)
    result["failed"] += sum(not same for same in completeness.values())
    result["status"] = "FAIL" if result["failed"] else "PASS"
    return list(results.values())


def checkpoint_observation(job, flink, now_ms, limit):
    if not job:
        return {"state": "MISSING"}
    if job["state"] != "RUNNING":
        return {"state": job["state"], "job_id": job["jid"]}
    completed = flink.checkpoints(job["jid"])["latest"].get("completed")
    acknowledged = completed.get("latest_ack_timestamp", 0) if completed else 0
    if acknowledged <= 0:
        return {"state": "NO_COMPLETED_CHECKPOINT", "job_id": job["jid"]}
    age = max(0, (now_ms - acknowledged) // 1000)
    return {"state": "HEALTHY" if age <= limit else "STALE_CHECKPOINT", "job_id": job["jid"],
            "checkpoint_id": completed["id"], "age_seconds": age}


def freshness_check(flink, session, batch, snapshots):
    limit = int(os.environ.get("QUALITY_FRESHNESS_SECONDS", "180"))
    if limit < 1:
        raise ValueError("QUALITY_FRESHNESS_SECONDS must be positive")
    observed_at = time.time()
    overview = {row["jid"]: row for row in flink.overview()}
    streams = sorted(deploy.jobs(batch).keys() - deploy.FINITE_JOBS)
    with control.connect() as connection, connection.cursor() as cursor:
        records = {key: control.active(cursor, key) or {} for key in streams}
    jobs = {key: checkpoint_observation(overview.get(records[key].get("flink_job_id")), flink,
                                        int(observed_at * 1000), limit) for key in streams}
    lake_last = None
    if snapshots[REPLAY] is not None:
        value = flink.sql(session, f"SELECT MAX(replay_time) FROM {pinned(REPLAY, snapshots)}")["rows"][0][0]
        lake_last = datetime.fromisoformat(value) if value else None
    with replay_connection() as source, source.cursor() as cursor:
        if lake_last:
            cursor.execute("""SELECT MAX(replay_time), MIN(CASE WHEN replay_time > %s THEN replay_time END)
                FROM replay_event""", (lake_last + timedelta(microseconds=999),))
        else:
            cursor.execute("SELECT MAX(replay_time), MIN(replay_time) FROM replay_event")
        source_last, first_pending = cursor.fetchone()
    state = replay_visibility(source_last, first_pending, jobs["cdc_replay_event"]["state"], observed_at, limit)
    evidence = {"limit_seconds": limit, "jobs": jobs, "replay_visibility": state,
                "replay_snapshot": snapshots[REPLAY], "source_latest_utc": str(source_last),
                "lake_latest_utc": str(lake_last), "first_pending_source_utc": str(first_pending)}
    failures = sum(row["state"] != "HEALTHY" for row in jobs.values())
    failures += state in {"HEARTBEAT_UNAVAILABLE", "STALE_SNAPSHOT"}
    return finding("Q15", REPLAY, len(jobs) + 1, failures, evidence, warn=True)


def replay_visibility(source_last, first_pending, heartbeat, observed_at, limit):
    state = "NO_SOURCE_EVENTS"
    if first_pending is not None:
        pending_time = first_pending.replace(tzinfo=timezone.utc).timestamp()
        return "STALE_SNAPSHOT" if observed_at - pending_time > limit else "PENDING"
    if source_last is not None:
        source_time = source_last.replace(tzinfo=timezone.utc)
        state = "CAUGHT_UP" if observed_at - source_time.timestamp() <= limit else "IDLE"
    if state in {"IDLE", "NO_SOURCE_EVENTS"} and heartbeat != "HEALTHY":
        return "HEARTBEAT_UNAVAILABLE"
    return state


def geography_check(flink, session, snapshots, originals, dimension=GEOGRAPHY):
    ods = pinned("ods.ods_geolocation", snapshots)
    dim = pinned(dimension, snapshots)
    customers = pinned("ods.ods_customer", snapshots)
    orders = pinned("ods.ods_trade_order", snapshots)
    expected = MODELS[GEOGRAPHY].select.replace("ods.ods_geolocation", ods)
    key_rows = flink.sql(session, f"""WITH expected AS ({expected}),
      actual AS (SELECT zip_prefix, customer_state, COUNT(*) AS copies
                 FROM {dim} GROUP BY zip_prefix, customer_state)
      SELECT COUNT(*), COUNT(CASE WHEN e.zip_prefix IS NULL OR a.zip_prefix IS NULL OR a.copies <> 1 THEN 1 END)
      FROM expected e FULL JOIN actual a ON e.zip_prefix=a.zip_prefix AND e.customer_state=a.customer_state""",
      timeout=240)["rows"][0]
    coverage = flink.sql(session, f"""WITH mapped AS (
      SELECT o.order_id, CASE WHEN g.zip_prefix IS NULL THEN 'UNKNOWN' ELSE 'MATCHED' END AS geo_status
      FROM {orders} o LEFT JOIN {customers} c ON o.customer_id=c.customer_id
      LEFT JOIN {dim} g ON LPAD(TRIM(c.customer_zip_code_prefix),5,'0')=g.zip_prefix
                        AND UPPER(TRIM(c.customer_state))=g.customer_state)
      SELECT COUNT(*), COUNT(DISTINCT order_id), COUNT(CASE WHEN geo_status='UNKNOWN' THEN 1 END)
      FROM mapped""", timeout=240)["rows"][0]
    row_count, distinct_orders, unmatched = coverage
    expected_orders = originals["ods_counts"].get("ods_trade_order")
    return finding("Q27", GEOGRAPHY, key_rows[0] + 2,
                   key_rows[1] + int(row_count != expected_orders) + int(distinct_orders != expected_orders),
                   {"snapshots": {ref: snapshots[ref] for ref in
                                  ("ods.ods_geolocation", "ods.ods_customer", "ods.ods_trade_order", dimension)},
                    "key_differences": key_rows[1], "source_orders": expected_orders,
                    "mapped_orders": row_count, "distinct_mapped_orders": distinct_orders,
                    "unknown_orders": unmatched, "matched_orders": row_count - unmatched})


def finding(rule, asset, checked, failed, evidence, warn=False):
    return {"rule_id": rule, "version": 1, "asset": asset, "checked": checked, "failed": failed,
            "status": ("WARN" if warn else "FAIL") if failed else "PASS", "evidence": evidence}


def scan(batch, ods_snapshots, originals):
    flink = Flink()
    with flink.session() as session:
        for sql in warehouse.catalog() + ["SET 'execution.runtime-mode' = 'batch'",
                                          "SET 'table.dynamic-table-options.enabled' = 'true'",
                                          "SET 'table.local-time-zone' = 'UTC'"]:
            flink.sql(session, sql)
        refs = (ORDER_FACT, ITEM_FACT, DAY_ORDERS, DAY_AMOUNTS, REPLAY)
        if batch == "C":
            refs += (GEOGRAPHY,)
        snapshots = {"ods." + name: value for name, value in ods_snapshots.items()}
        snapshots.update({ref: latest_snapshot(flink, session, ref) for ref in refs})
        results = trade_checks(flink, session, snapshots, originals)
        results.append(freshness_check(flink, session, batch, snapshots))
        if batch == "C":
            results.append(geography_check(flink, session, snapshots, originals))
        return results
