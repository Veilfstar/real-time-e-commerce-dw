"""Verify completed MySQL business tables and replay markers against the audited source."""
import argparse
import json

from .audit import EXPECTED
from .replay import connect
from .source import TABLES


def reconcile(batch):
    expected = json.loads(EXPECTED.read_text(encoding="utf-8"))
    report = {"counts": {}, "metrics": {}, "differences": {}}
    with connect() as connection, connection.cursor() as cursor:
        cursor.execute("START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY")
        for table, spec in TABLES.items():
            if spec["batch"] <= batch:
                cursor.execute(f"SELECT COUNT(*) FROM `{table}`")
                actual = cursor.fetchone()[0]
                report["counts"][table] = actual
                if actual != expected["counts"][table]:
                    report["differences"][table] = [expected["counts"][table], actual]
        statements = {
            "item_centavos": "SELECT SUM(price)*100 FROM order_items",
            "freight_centavos": "SELECT SUM(freight_value)*100 FROM order_items",
            "delivered_item_centavos": """SELECT SUM(i.price)*100 FROM order_items i JOIN orders o
                                          ON i.order_id=o.order_id WHERE o.order_status='delivered'""",
            "delivered_orders": "SELECT COUNT(*) FROM orders WHERE order_status='delivered'",
            "canceled_orders": "SELECT COUNT(*) FROM orders WHERE order_status='canceled'",
            "unique_customers": "SELECT COUNT(DISTINCT customer_unique_id) FROM customers",
        }
        if batch >= "B":
            statements["payment_centavos"] = "SELECT SUM(payment_value)*100 FROM order_payments"
        for metric, statement in statements.items():
            cursor.execute(statement)
            result = cursor.fetchone()[0]
            actual = int(result) if result is not None else None
            report["metrics"][metric] = actual
            if actual != expected[metric]:
                report["differences"][metric] = [expected[metric], actual]
        cursor.execute("""SELECT @@global.log_bin, @@global.binlog_format, @@global.binlog_row_image,
                          @@global.server_id""")
        binlog, mode, image, sid = cursor.fetchone()
        report["binlog"] = {"enabled": bool(binlog), "format": mode, "row_image": image, "server_id": sid}
        if not binlog or mode != "ROW" or image != "FULL" or not sid:
            report["differences"]["binlog"] = report["binlog"]
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--batch", choices=("A", "B", "C"), default="A")
    args = parser.parse_args()
    report = reconcile(args.batch)
    print(json.dumps(report, indent=2))
    if report["differences"]:
        raise SystemExit(20)
