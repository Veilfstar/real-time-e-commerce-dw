"""Execute all ten A-batch metric definitions and compare with independent source totals."""
import json
from datetime import date, timedelta
from decimal import Decimal
import os

from . import semantic, warehouse
from .audit import EXPECTED


def run():
    truth = json.loads(EXPECTED.read_text(encoding="utf-8"))
    total, delivered = truth["counts"]["orders"], truth["delivered_orders"]
    delivered_money = Decimal(truth["delivered_item_centavos"]) / 100
    expected = {
        "order_count": total, "delivered_order_count": delivered, "canceled_order_count": truth["canceled_orders"],
        "cancel_rate": Decimal(truth["canceled_orders"]) / total, "item_amount": Decimal(truth["item_centavos"]) / 100,
        "delivered_item_amount": delivered_money, "freight_amount": Decimal(truth["freight_centavos"]) / 100,
        "item_line_count": truth["counts"]["order_items"], "delivered_avg_order_amount": delivered_money / delivered,
        "replay_ingest_count": total,
    }
    db = warehouse.identifier(os.environ["DORIS_DATABASE"])
    evidence = {}
    with semantic.connect() as connection, connection.cursor() as cursor:
        cursor.execute(f"SELECT MIN(DATE(replay_minute)) AS first_day, MAX(DATE(replay_minute)) AS last_day "
                       f"FROM {db}.ads_replay_overview")
        span = cursor.fetchone()
        if not span["first_day"] or not span["last_day"]:
            raise RuntimeError("Replay dashboard has no actual date interval")
        for metric, correct in expected.items():
            start, end = ((span["first_day"], span["last_day"] + timedelta(days=1))
                          if metric == "replay_ingest_count" else (date(2016, 9, 1), date(2018, 11, 1)))
            sql, params, source = semantic.compile_query([metric], [], start, end)
            cursor.execute(sql, params)
            actual = cursor.fetchone()[metric]
            tolerance = {"cancel_rate": Decimal("0.000001"),
                         "delivered_avg_order_amount": Decimal("0.01")}.get(metric, Decimal(0))
            passed = actual is not None and abs(Decimal(str(actual)) - Decimal(correct)) <= tolerance
            evidence[metric] = {"expected": str(correct), "actual": str(actual), "pass": passed, "sources": source}
    return evidence


if __name__ == "__main__":
    evidence = run()
    print(json.dumps(evidence, indent=2))
    if not all(result["pass"] for result in evidence.values()):
        raise SystemExit(20)
