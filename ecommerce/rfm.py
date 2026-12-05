"""Compute the versioned Olist customer RFM result as of a fixed business day."""
import argparse
import json
import os
from datetime import date

from .warehouse import identifier

VERSION = "fixed-2018-v1"


def calculate(as_of):
    import pymysql

    db = identifier(os.environ["DORIS_DATABASE"])
    target = f"{db}.ads_customer_rfm"
    query = f"""
        INSERT OVERWRITE TABLE {target}
        SELECT CAST(%s AS DATE), customer_unique_id, recency, frequency, monetary,
               CASE WHEN recency <= 90 AND frequency >= 2 AND monetary >= 250 THEN 'champion'
                    WHEN recency <= 90 AND frequency >= 2 THEN 'repeat_recent'
                    WHEN recency > 365 THEN 'inactive' ELSE 'standard' END,
               %s
        FROM (
            SELECT customer_unique_id, DATEDIFF(%s, MAX(biz_date)) AS recency,
                   SUM(delivered_order_count) AS frequency, SUM(delivered_item_amount) AS monetary
            FROM {db}.dws_customer_trade_1d
            WHERE biz_date < %s
            GROUP BY customer_unique_id
        ) scored
    """
    with pymysql.connect(host=os.environ["DORIS_HOST"], port=int(os.getenv("DORIS_PORT", "9030")),
                         user=os.environ["DORIS_ADMIN_USER"], password=os.environ["DORIS_ADMIN_PASSWORD"],
                         autocommit=True, read_timeout=120) as connection, connection.cursor() as cursor:
        cursor.execute(f"SELECT COUNT(*) FROM {db}.dws_customer_trade_1d WHERE biz_date<%s", (as_of,))
        if not cursor.fetchone()[0]:
            raise RuntimeError("No delivered order customer aggregate for this business period")
        cursor.execute(query, (as_of, VERSION, as_of, as_of))
        cursor.execute(f"SELECT segment,COUNT(*) FROM {target} WHERE as_of_date=%s GROUP BY segment", (as_of,))
        return {"as_of_date": as_of.isoformat(), "version": VERSION, "segments": dict(cursor.fetchall())}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--as-of", type=date.fromisoformat, default=date(2018, 10, 18))
    args = parser.parse_args()
    print(json.dumps(calculate(args.as_of), indent=2))
