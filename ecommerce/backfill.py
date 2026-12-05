"""Stage and reconcile Olist aggregates from fixed Paimon inputs."""
import argparse
import hashlib
import json
import re
from datetime import date

from . import control, warehouse
from .flink import Flink
from .model import ITEM_AMOUNTS, MODELS

TARGET = "dws.dws_trade_amount_1d"
SOURCE = "dwd.dwd_trade_order_item"
PAYMENT_TARGET = "dws.dws_payment_type_1d"
REVIEW_TARGET = "dws.dws_review_order_1d"
LOGISTICS_TARGET = "dws.dws_logistics_region_1d"
CUSTOMER_DAILY = "dws.dws_customer_trade_1d"
CUSTOMER_LIFETIME = "dws.dws_customer_lifetime"
REGION_TARGET = "dws.dws_trade_region_1d"
EXTENSION_SOURCES = {
    PAYMENT_TARGET: ("dwd.dwd_trade_payment", "order_date"),
    REVIEW_TARGET: ("dwd.dwd_order_review", "review_date"),
    LOGISTICS_TARGET: ("dwd.dwd_trade_logistics", "biz_date"),
}
MULTI_INPUT_TARGETS = (CUSTOMER_DAILY, CUSTOMER_LIFETIME, REGION_TARGET)
SWITCH_TARGETS = (TARGET, *EXTENSION_SOURCES)
TARGETS = (*SWITCH_TARGETS, *MULTI_INPUT_TARGETS)
TARGET_BY_BATCH = {"A": TARGET, "B": PAYMENT_TARGET, "C": REVIEW_TARGET}
DDL = """CREATE TABLE IF NOT EXISTS backfill_run (
    id VARCHAR(64) NOT NULL PRIMARY KEY,
    date_start DATE NOT NULL, date_end DATE NOT NULL, snapshot_id BIGINT NOT NULL,
    staging_asset VARCHAR(96) NOT NULL, job_id CHAR(32), status VARCHAR(32) NOT NULL,
    evidence JSON, recorded_at TIMESTAMP(6) DEFAULT CURRENT_TIMESTAMP(6)
) ENGINE=InnoDB"""


def result_rows(flink, session, model, relation):
    projection = ", ".join(f"CAST({name} AS STRING) AS {name}" if kind.startswith("DECIMAL") else name
                           for name, kind in model.columns.items())
    return flink.sql(session, f"SELECT {projection} FROM {relation} ORDER BY {', '.join(model.key)}")["rows"]


def aggregate_select(model, source, relation):
    if model.select.count(f"FROM {source}") != 1 or model.inputs != (source,):
        raise RuntimeError("Backfill source differs from the streaming model")
    return model.select.replace(f"FROM {source}", f"FROM {relation}", 1)


def snapshot_set(target, snapshot_id=None, source_snapshots=None):
    if target not in TARGETS:
        raise ValueError("Unknown backfill target")
    inputs = MODELS[target].inputs
    if source_snapshots is None and len(inputs) == 1:
        source_snapshots = {inputs[0]: snapshot_id}
    elif snapshot_id is not None:
        raise ValueError("Use either one snapshot ID or an explicit snapshot for every input")
    if (source_snapshots is None or set(source_snapshots) != set(inputs)
            or any(type(value) is not int or value < 1 for value in source_snapshots.values())):
        raise ValueError("Supply one positive snapshot ID for every modeled input")
    return {asset: source_snapshots[asset] for asset in inputs}


def snapshot_arguments(values):
    result = {}
    for value in values:
        asset, _, number = value.partition("=")
        if not re.fullmatch(r"[a-z_]+\.[a-z_0-9]+=\d+", value) or asset in result:
            raise ValueError("Use distinct input arguments in the form layer.table=SNAPSHOT")
        result[asset] = int(number)
    return result or None


def tagged_inputs(model, target, tag, start, end):
    relations = {asset: f"{asset} /*+ OPTIONS('scan.tag-name' = '{tag}') */" for asset in model.inputs}
    filters = {}
    for asset, relation in relations.items():
        date_field = EXTENSION_SOURCES.get(target, (None, "biz_date"))[1]
        filters[asset] = f"{relation} WHERE {date_field}>=DATE '{start}' AND {date_field}<DATE '{end}'"
    if target == TARGET:
        filtered = filters[model.inputs[0]]
        return f"SELECT biz_date,{ITEM_AMOUNTS},SUM(freight_value),COUNT(*) FROM {filtered} GROUP BY biz_date", filtered
    if target in EXTENSION_SOURCES:
        asset = model.inputs[0]
        return aggregate_select(model, asset, f"(SELECT * FROM {filters[asset]}) AS frozen"), filters[asset]
    selection = model.select
    for asset in model.inputs:
        clause = re.compile(r"\bFROM " + re.escape(asset) + r"(?![A-Za-z0-9_])")
        relation = relations[asset] if target == CUSTOMER_LIFETIME else f"(SELECT * FROM {filters[asset]})"
        selection, count = clause.subn(lambda _: f"FROM {relation}", selection)
        if count != 1:
            raise RuntimeError("Backfill source differs from the streaming model")
    return selection, filters[model.inputs[0]]


def ensure_snapshot(flink, session, asset, snapshot_id, tag, *, create):
    layer, table = asset.split(".")
    tag_query = f"SELECT snapshot_id FROM {layer}.`{table}$tags` WHERE tag_name='{tag}'"
    existing = flink.sql(session, tag_query)["rows"]
    if not existing and not create:
        rows = flink.sql(session, f"SELECT snapshot_id FROM {layer}.`{table}$snapshots`")["rows"]
        if not any(int(row[0]) == snapshot_id for row in rows):
            raise ValueError(f"Requested input snapshot is unavailable: {asset}")
        return
    if not existing:
        flink.sql(session, f"CALL sys.create_tag('{asset}', '{tag}', CAST({snapshot_id} AS BIGINT))")
        existing = flink.sql(session, tag_query)["rows"]
    if len(existing) != 1 or int(existing[0][0]) != snapshot_id:
        raise RuntimeError(f"Backfill tag does not identify the requested snapshot: {asset}")


def calculated_rows(flink, session, model, selection):
    return result_rows(flink, session, model, f"({selection}) AS expected({', '.join(model.columns)})")


def extension_evidence(flink, session, model, selection, staging, filtered):
    expected = calculated_rows(flink, session, model, selection)
    actual = result_rows(flink, session, model, staging)
    if model.ref == CUSTOMER_LIFETIME:
        def summary(rows):
            data = json.dumps(rows, ensure_ascii=False, separators=(",", ":")).encode()
            return {"groups": len(rows), "sha256": hashlib.sha256(data).hexdigest()}

        days = flink.sql(session, f"SELECT COUNT(DISTINCT biz_date) FROM {filtered}")["rows"][0][0]
        return {"expected": summary(expected), "actual": summary(actual), "reconciled_days": int(days),
                "reconciled_groups": len(expected), "days_with_differences": [],
                "history_scope": "FULL_HISTORY", "comparison": "ordered_customer_rows_sha256"}
    key_length = len(model.key)
    sides = [{tuple(row[:key_length]): row[key_length:] for row in rows} for rows in (expected, actual)]
    keys = sides[0].keys() | sides[1].keys()
    differences = sorted({key[0] for key in keys if sides[0].get(key) != sides[1].get(key)})
    return {"expected": expected, "actual": actual, "reconciled_days": len({row[0] for row in expected}),
            "reconciled_groups": len(expected), "days_with_differences": differences}


def stage(run_id, start, end, snapshot_id=None, target=TARGET, *, source_snapshots=None):
    if not run_id or len(run_id) > 64 or start >= end:
        raise ValueError("Invalid backfill boundary")
    snapshots = snapshot_set(target, snapshot_id, source_snapshots)
    source, snapshot_id = next(iter(snapshots.items()))
    model = MODELS[target]
    token = hashlib.sha256(run_id.encode()).hexdigest()[:20]
    prefix = "trade_amount" if target == TARGET else model.name
    staging = f"staging.{prefix}_{token}"
    tag = f"backfill_{token}"
    flink = Flink()
    selection, filtered = tagged_inputs(model, target, tag, start, end)
    with control.connect() as connection, connection.cursor() as cursor:
        cursor.execute(DDL)
        with (control.lock(cursor, "backfill-run:" + run_id.casefold()),
              control.lock(cursor, "maintenance:" + target)):
            cursor.execute("SELECT * FROM backfill_run WHERE id=%s", (run_id,))
            old = cursor.fetchone()
            if old:
                if (old["date_start"], old["date_end"], old["snapshot_id"]) != (start, end, snapshot_id):
                    raise ValueError("Backfill ID already refers to a different input boundary")
                if old["staging_asset"] != staging:
                    raise ValueError("Backfill ID already refers to a different target")
                evidence = json.loads(old["evidence"] or "{}")
                if evidence.get("source_snapshots", {source: old["snapshot_id"]}) != snapshots:
                    raise ValueError("Backfill ID already refers to different source snapshots")
                if old["status"] == "VALIDATED":
                    return evidence
                raise RuntimeError(f"Previous backfill {old['status']}. Inspect before starting another run.")
            with flink.session() as session:
                for statement in warehouse.catalog() + [
                    "SET 'execution.runtime-mode' = 'batch'",
                    "SET 'table.dynamic-table-options.enabled' = 'true'",
                    f"SET 'pipeline.name' = 'olist:backfill:{token}'",
                ]:
                    flink.sql(session, statement)
                for asset, version in snapshots.items():
                    ensure_snapshot(flink, session, asset, version, tag, create=False)
                cursor.execute("""INSERT INTO backfill_run (id,date_start,date_end,snapshot_id,staging_asset,status,evidence)
                                  VALUES (%s,%s,%s,%s,%s,'STAGING',%s)""",
                               (run_id, start, end, snapshot_id, staging, json.dumps({"source_snapshots": snapshots})))
                for asset, version in snapshots.items():
                    ensure_snapshot(flink, session, asset, version, tag, create=True)
                flink.sql(session, warehouse.paimon(staging, model.columns, model.key, "none"))
                result = flink.sql(session, f"INSERT OVERWRITE {staging} {selection}")
                job_id = result["job_id"]
                if not job_id:
                    raise RuntimeError("Backfill submission did not yield a Job ID")
                cursor.execute("UPDATE backfill_run SET job_id=%s WHERE id=%s", (job_id, run_id))
                flink.wait_finished(job_id, 600)
                if target != TARGET:
                    evidence = extension_evidence(flink, session, model, selection, staging, filtered)
                    evidence.update(snapshot_id=snapshot_id, snapshot_tag=tag, staging_asset=staging,
                                    job_id=job_id, source_asset=source, target_asset=target, source_snapshots=snapshots)
                    return finish(cursor, run_id, evidence)
                expected = flink.sql(session, f"""SELECT item_lines,CAST(total AS STRING),
                        CAST(delivered AS STRING),CAST(freight AS STRING)
                        FROM (SELECT COUNT(*) AS item_lines, {ITEM_AMOUNTS}, SUM(freight_value)
                              FROM {filtered}) AS sums(item_lines,total,delivered,freight)""")["rows"]
                actual = flink.sql(session, f"""SELECT COALESCE(SUM(item_line_count),0),
                        CAST(SUM(item_amount) AS STRING),CAST(SUM(delivered_item_amount) AS STRING),
                        CAST(SUM(freight_amount) AS STRING) FROM {staging}""")["rows"]
                expected_days = flink.sql(session, f"""SELECT day_key,line_count,
                        CAST(total AS STRING),CAST(delivered AS STRING),CAST(freight AS STRING)
                        FROM (SELECT biz_date,COUNT(*),{ITEM_AMOUNTS},SUM(freight_value)
                              FROM {filtered} GROUP BY biz_date) AS totals(day_key,line_count,total,delivered,freight)
                        ORDER BY day_key""")["rows"]
                actual_days = flink.sql(session, f"""SELECT biz_date,item_line_count,
                        CAST(item_amount AS STRING),CAST(delivered_item_amount AS STRING),
                        CAST(freight_amount AS STRING) FROM {staging} ORDER BY biz_date""")["rows"]
                expected_by_day = {entry[0]: entry[1:] for entry in expected_days}
                actual_by_day = {entry[0]: entry[1:] for entry in actual_days}
                differences = sorted(day for day in expected_by_day.keys() | actual_by_day.keys()
                                     if expected_by_day.get(day) != actual_by_day.get(day))
                evidence = {"snapshot_id": snapshot_id, "snapshot_tag": tag, "staging_asset": staging,
                            "expected": expected, "actual": actual, "job_id": job_id,
                            "reconciled_days": len(expected_days), "days_with_differences": differences}
                return finish(cursor, run_id, evidence)


def finish(cursor, run_id, evidence):
    status = "VALIDATED" if evidence["expected"] == evidence["actual"] and not evidence["days_with_differences"] else "FAILED"
    cursor.execute("UPDATE backfill_run SET status=%s,evidence=%s WHERE id=%s", (status, json.dumps(evidence), run_id))
    if status == "FAILED":
        raise RuntimeError("Backfill reconciliation failed")
    return evidence


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--start", type=date.fromisoformat, required=True)
    parser.add_argument("--end-exclusive", type=date.fromisoformat, required=True)
    parser.add_argument("--snapshot-id", type=int)
    parser.add_argument("--input-snapshot", action="append", default=[])
    parser.add_argument("--target", choices=TARGETS, default=TARGET)
    args = parser.parse_args()
    print(json.dumps(stage(args.run_id, args.start, args.end_exclusive, args.snapshot_id, args.target,
                           source_snapshots=snapshot_arguments(args.input_snapshot)), indent=2))
