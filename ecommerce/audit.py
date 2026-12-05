"""Recompute Olist source baselines in integer centavos."""
import argparse
import csv
import json
from collections import Counter, defaultdict
from pathlib import Path

from .source import COORDINATE, DATASETS, ROOT, TABLES, records

EXPECTED = ROOT / "tests/baseline/olist_expected.json"
REPORTS = ROOT / "reports/audit"


def audit(directory):
    counts, duplicates, missing, foreign_keys = {}, {}, {}, {}
    identities = {}
    order_status = {}
    items_by_order, payments_by_order = defaultdict(int), defaultdict(int)
    amounts = Counter()
    review_ids, geography = set(), set()
    reviews_repeated = geo_repeated = 0
    time_issues = Counter()
    purchase_start = purchase_end = None
    real_customers = set()
    order = ("customers", "category_translation", "products", "sellers", "orders",
             "order_items", "order_payments", "reviews", "geolocation")
    links = {
        "products": {"product_category_name": "category_translation"},
        "orders": {"customer_id": "customers"},
        "order_items": {"order_id": "orders", "product_id": "products", "seller_id": "sellers"},
        "order_payments": {"order_id": "orders"},
        "reviews": {"order_id": "orders"},
    }
    for table in order:
        spec = TABLES[table]
        seen, nulls, orphaned = set(), Counter(), Counter()
        counts[table] = duplicates[table] = 0
        for ordinal, row in records(table, directory):
            counts[table] = ordinal
            if table != "geolocation":
                key = tuple(row[col] for col in spec["key"])
                duplicates[table] += key in seen
                seen.add(key)
            nulls.update(col for col, val in row.items() if val is None)
            for col, target in links.get(table, {}).items():
                if row[col] is not None and (row[col],) not in identities[target]:
                    orphaned[col] += 1
            if table == "customers":
                real_customers.add(row["customer_unique_id"])
            elif table == "orders":
                oid = row["order_id"]
                order_status[oid] = row["order_status"]
                purchase = row["order_purchase_timestamp"]
                purchase_start = purchase if purchase_start is None else min(purchase, purchase_start)
                purchase_end = purchase if purchase_end is None else max(purchase, purchase_end)
                approved = row["order_approved_at"]
                carrier = row["order_delivered_carrier_date"]
                delivered = row["order_delivered_customer_date"]
                if approved and approved < purchase:
                    time_issues["approval_before_purchase"] += 1
                if carrier and approved and carrier < approved:
                    time_issues["carrier_before_approval"] += 1
                if delivered and carrier and delivered < carrier:
                    time_issues["delivery_before_carrier"] += 1
            elif table == "order_items":
                price = int(row["price"] * 100)
                freight = int(row["freight_value"] * 100)
                amounts["item_centavos"] += price
                amounts["freight_centavos"] += freight
                if order_status.get(row["order_id"]) == "delivered":
                    amounts["delivered_item_centavos"] += price
                items_by_order[row["order_id"]] += price + freight
            elif table == "order_payments":
                value = int(row["payment_value"] * 100)
                amounts["payment_centavos"] += value
                payments_by_order[row["order_id"]] += value
            elif table == "reviews":
                reviews_repeated += row["review_id"] in review_ids
                review_ids.add(row["review_id"])
                if row["review_answer_timestamp"] and row["review_creation_date"] and row["review_answer_timestamp"] < row["review_creation_date"]:
                    time_issues["review_response_before_creation"] += 1
            elif table == "geolocation":
                geo = tuple(row[col] for col in spec["columns"])
                geo_repeated += geo in geography
                geography.add(geo)
                for col in COORDINATE:
                    limit = 90 if col.endswith("_lat") else 180
                    if row[col] is not None and abs(row[col]) > limit:
                        time_issues[f"{col}_outside_bounds"] += 1
        identities[table] = seen
        missing[table] = dict(nulls)
        foreign_keys[table] = dict(orphaned)
    return {
        "counts": counts, "total_rows": sum(counts.values()),
        "source_sha256": {table: spec["sha256"] for table, spec in TABLES.items()},
        "purchase_start": str(purchase_start), "purchase_end": str(purchase_end),
        "unique_customers": len(real_customers - {None}),
        "delivered_orders": sum(status == "delivered" for status in order_status.values()),
        "canceled_orders": sum(status == "canceled" for status in order_status.values()),
        **amounts,
        "orders_without_payments": len(order_status.keys() - payments_by_order.keys()),
        "orders_without_items": len(order_status.keys() - items_by_order.keys()),
        "payment_item_differences": sum(abs(payments_by_order[key] - items_by_order[key]) > 1
                                        for key in payments_by_order.keys() & items_by_order.keys() & order_status.keys()),
        "review_id_repeated": reviews_repeated, "review_composite_repeated": duplicates["reviews"],
        "geolocation_redundant_rows": geo_repeated,
        "products_missing_category": missing["products"].get("product_category_name", 0),
        "missing_order_milestones": {key: missing["orders"].get(key, 0) for key in
                                     ("order_approved_at", "order_delivered_carrier_date", "order_delivered_customer_date")},
        "primary_key_duplicates": duplicates, "missing_fields": missing,
        "orphaned_foreign_keys": foreign_keys, "anomalies": dict(time_issues),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--datasets", type=Path, default=DATASETS)
    parser.add_argument("--output", type=Path, default=REPORTS)
    args = parser.parse_args()
    result = audit(args.datasets)
    baseline = json.loads(EXPECTED.read_text(encoding="utf-8"))
    differences = {name: {"expected": expected, "actual": result.get(name)}
                   for name, expected in baseline.items() if result.get(name) != expected}
    result["baseline_differences"] = differences
    args.output.mkdir(parents=True, exist_ok=True)
    (args.output / "source_audit.json").write_text(json.dumps(result, indent=2, sort_keys=True) + "\n",
                                                  encoding="utf-8")
    with (args.output / "source_counts.csv").open("w", newline="", encoding="utf-8") as stream:
        writer = csv.writer(stream)
        writer.writerow(("source", "rows", "primary_key_duplicates", "sha256"))
        for table, count in result["counts"].items():
            writer.writerow((table, count, result["primary_key_duplicates"][table], result["source_sha256"][table]))
    if differences:
        raise SystemExit(f"Baseline differs: {json.dumps(differences, ensure_ascii=False)}")
    print(f"Verified {result['total_rows']:,} rows across {len(result['counts'])} source files")


if __name__ == "__main__":
    main()
