"""Read-only cross-system reconciliation of the completed original Olist replay."""
import argparse
import json
import os
from decimal import Decimal

from . import semantic, warehouse
from .audit import EXPECTED
from .flink import Flink
from .source import TABLES, records


def validate_lake(batch, snapshot_ids=None):
    baseline = json.loads(EXPECTED.read_text(encoding="utf-8"))
    flink = Flink()
    result = {"ods_counts": {}, "snapshot_ids": {}, "metrics": {}, "differences": {}}
    with flink.session() as session:
        for statement in warehouse.catalog() + ["SET 'execution.runtime-mode' = 'batch'",
                                                "SET 'table.dynamic-table-options.enabled' = 'true'"]:
            flink.sql(session, statement)
        for name, spec in TABLES.items():
            if spec["batch"] > batch:
                continue
            ref = spec["asset"]
            if snapshot_ids is None:
                snapshots = flink.sql(session, f"SELECT MAX(snapshot_id) FROM ods.`{ref}$snapshots`")["rows"]
                snapshot_id = snapshots[0][0] if snapshots else None
            else:
                snapshot_id = snapshot_ids.get(ref)
            result["snapshot_ids"][ref] = snapshot_id
            if snapshot_id is None:
                result["differences"][ref] = "No committed Paimon snapshot"
                continue
            amounts = {"order_items": (("price", "item_centavos"), ("freight_value", "freight_centavos")),
                       "order_payments": (("payment_value", "payment_centavos"),)}.get(name, ())
            expressions = ["COUNT(*)", *(f"CAST(SUM({field})*100 AS BIGINT)" for field, _ in amounts)]
            relation = f"ods.{ref} /*+ OPTIONS('scan.snapshot-id' = '{int(snapshot_id)}') */"
            actual, *totals = flink.sql(session, f"SELECT {', '.join(expressions)} FROM {relation}")["rows"][0]
            expected = baseline["counts"][name]
            result["ods_counts"][ref] = actual
            if int(actual) != expected:
                result["differences"][ref] = [expected, actual]
            for (_, metric), total in zip(amounts, totals, strict=True):
                result["metrics"][metric] = total
                if total != baseline[metric]:
                    result["differences"][metric] = [baseline[metric], total]
    return result


def validate_doris(database=None, external_catalog=None):
    baseline = json.loads(EXPECTED.read_text(encoding="utf-8"))
    db = warehouse.identifier(database or os.environ["DORIS_DATABASE"])
    catalog = warehouse.identifier(external_catalog or os.environ["DORIS_EXTERNAL_CATALOG"])
    checks = {
        "orders_view": (f"SELECT SUM(order_count) FROM {db}.ads_trade_daily_report", baseline["counts"]["orders"]),
        "delivered_view": (f"SELECT SUM(delivered_order_count) FROM {db}.ads_trade_daily_report", baseline["delivered_orders"]),
        "canceled_view": (f"SELECT SUM(canceled_order_count) FROM {db}.ads_trade_daily_report", baseline["canceled_orders"]),
        "item_centavos_view": (f"SELECT SUM(item_amount)*100 FROM {db}.ads_trade_daily_report", baseline["item_centavos"]),
        "freight_centavos_view": (f"SELECT SUM(freight_amount)*100 FROM {db}.ads_trade_daily_report", baseline["freight_centavos"]),
        "delivered_item_centavos_view": (f"SELECT SUM(delivered_item_amount)*100 FROM {db}.ads_trade_daily_report",
                                         baseline["delivered_item_centavos"]),
        "external_orders": (f"SELECT COUNT(*) FROM {catalog}.dwd.dwd_trade_order", baseline["counts"]["orders"]),
        "external_item_centavos": (f"SELECT SUM(price)*100 FROM {catalog}.dwd.dwd_trade_order_item", baseline["item_centavos"]),
    }
    return doris_checks(checks)


def doris_checks(checks):
    result = {"actual": {}, "differences": {}}
    with semantic.connect() as conn, conn.cursor() as cursor:
        for name, (sql, expected) in checks.items():
            cursor.execute(sql)
            actual = next(iter(cursor.fetchone().values()))
            result["actual"][name] = str(actual) if isinstance(actual, Decimal) else actual
            if actual != expected:
                result["differences"][name] = {"expected": expected, "actual": result["actual"][name]}
    return result


def validate_extensions(batch, database=None, external_catalog=None):
    baseline = json.loads(EXPECTED.read_text(encoding="utf-8"))
    db = warehouse.identifier(database or os.environ["DORIS_DATABASE"])
    ext = warehouse.identifier(external_catalog or os.environ["DORIS_EXTERNAL_CATALOG"])
    buyers = {}
    for _, row in records("customers"):
        buyers[row["customer_id"]] = row["customer_unique_id"]
    delivered_customers = set()
    delivered = 0
    duration_samples = on_time_samples = on_time_count = seconds = 0
    for _, row in records("orders"):
        if row["order_status"] != "delivered":
            continue
        delivered += 1
        delivered_customers.add(buyers[row["customer_id"]])
        carrier = row["order_delivered_carrier_date"]
        actual = row["order_delivered_customer_date"]
        estimate = row["order_estimated_delivery_date"]
        if actual and carrier and actual >= carrier:
            duration_samples += 1
            seconds += int((actual - carrier).total_seconds())
        if actual and estimate:
            on_time_samples += 1
            on_time_count += actual.date() <= estimate.date()
    checks = {
        "payments": (f"SELECT SUM(payment_record_count) FROM {db}.ads_payment_analysis", baseline["counts"]["order_payments"]),
        "payment_centavos": (f"SELECT SUM(payment_amount)*100 FROM {db}.ads_payment_analysis", baseline["payment_centavos"]),
        "customers": (f"SELECT COUNT(*) FROM {db}.ads_customer_value", len(delivered_customers)),
        "lifetime_orders": (f"SELECT SUM(delivered_order_count) FROM {db}.ads_customer_value", delivered),
        "logistics_total_seconds": (f"SELECT SUM(delivery_seconds) FROM {db}.ads_logistics_analysis", seconds),
        "logistics_samples": (f"SELECT SUM(duration_samples) FROM {db}.ads_logistics_analysis", duration_samples),
        "on_time_samples": (f"SELECT SUM(on_time_samples) FROM {db}.ads_logistics_analysis", on_time_samples),
        "on_time_orders": (f"SELECT SUM(on_time_count) FROM {db}.ads_logistics_analysis", on_time_count),
    }
    if batch == "C":
        ratings = [row["review_score"] for _, row in records("reviews")
                   if row["review_creation_date"] and row["review_score"] in range(1, 6)]
        checks.update({
            "review_count": (f"SELECT SUM(review_count) FROM {db}.ads_review_analysis", len(ratings)),
            "review_score_sum": (f"SELECT SUM(score_sum) FROM {db}.ads_review_analysis", sum(ratings)),
            "review_bad_count": (f"SELECT SUM(bad_review_count) FROM {db}.ads_review_analysis",
                                 sum(score <= 2 for score in ratings)),
            "geography_ods": (f"SELECT COUNT(*) FROM {ext}.ods.ods_geolocation", baseline["counts"]["geolocation"]),
            "region_orders": (f"SELECT SUM(order_count) FROM {db}.ads_trade_region", baseline["counts"]["orders"]),
            "region_item_centavos": (f"SELECT SUM(item_amount)*100 FROM {db}.ads_trade_region", baseline["item_centavos"]),
        })
    return doris_checks(checks)


def validate_payments():
    """Compare every payment key and every daily payment type in a quiet test window."""
    from pymysql.cursors import SSCursor
    from . import cdc_alignment, replay

    catalog = warehouse.identifier(os.environ["DORIS_EXTERNAL_CATALOG"])
    db = warehouse.identifier(os.environ["DORIS_DATABASE"])
    counts = cdc_alignment.verify({"order_payments"})["matched"]
    expected = {}
    with (replay.connect() as mysql, mysql.cursor(SSCursor) as src,
          semantic.connect() as doris, doris.cursor(SSCursor) as dest):
        src.execute("""SELECT p.order_id,p.payment_sequential,DATE(o.order_purchase_timestamp),
                       COALESCE(p.payment_type,'UNKNOWN'),p.payment_installments,p.payment_value
                       FROM order_payments p JOIN orders o ON p.order_id=o.order_id
                       ORDER BY p.order_id,p.payment_sequential""")
        dest.execute(f"""SELECT order_id,payment_sequential,order_date,payment_type,
                         payment_installments,payment_value FROM {catalog}.dwd.dwd_trade_payment
                         ORDER BY order_id,payment_sequential""")

        def accumulate():
            for row in src:
                key = row[2:4]
                amount, lines = expected.get(key, (Decimal(0), 0))
                expected[key] = (amount + row[5], lines + 1)
                yield row

        counts["detail"] = cdc_alignment.compare(accumulate(), dest, "payment detail")
        if counts["detail"] != counts["order_payments"]:
            raise RuntimeError("Missing order for source payment")
        for layer, schema in (("daily", catalog + ".dws"), ("serving", db)):
            dest.execute(f"""SELECT order_date,payment_type,payment_amount,payment_record_count
                             FROM {schema}.dws_payment_type_1d ORDER BY order_date,payment_type""")
            rows = (key + expected[key] for key in sorted(expected))
            counts[layer] = cdc_alignment.compare(rows, dest, layer)
    return {"matched": counts, "differences": {}}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("target", choices=("lake", "doris", "extensions", "payments"))
    parser.add_argument("--batch", choices=("A", "B", "C"), default="A")
    parser.add_argument("--database")
    parser.add_argument("--external-catalog")
    args = parser.parse_args()
    if args.target == "extensions" and args.batch == "A":
        parser.error("Extension checks require B or C")
    if bool(args.database) != bool(args.external_catalog) or (args.target in ("lake", "payments") and args.database):
        parser.error("Set both serving selectors for a Doris or extension check")
    operations = {"lake": lambda: validate_lake(args.batch),
                  "payments": validate_payments,
                  "doris": lambda: validate_doris(args.database, args.external_catalog),
                  "extensions": lambda: validate_extensions(args.batch, args.database, args.external_catalog)}
    result = operations[args.target]()
    print(json.dumps(result, indent=2))
    if result["differences"]:
        raise SystemExit(20)
