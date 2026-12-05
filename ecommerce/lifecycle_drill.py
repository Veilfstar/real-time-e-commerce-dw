"""Replay order lifecycles in an isolated MySQL test database and verify audit evidence."""
import argparse
import json
import os

from . import replay
from .compatibility import admin
from .source import DATASETS, records
from .warehouse import identifier


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("database")
    args = parser.parse_args()
    business = identifier(os.environ["MYSQL_DATABASE"])
    scenario = identifier(args.database)
    if not business.endswith("_test") or not scenario.endswith("_scenario"):
        parser.error("use isolated _test and _scenario databases")
    run_id = "historical_lifecycle"
    with replay.connect() as source, source.cursor() as query:
        query.execute("SELECT order_status,COUNT(*) FROM orders GROUP BY order_status")
        baseline = dict(query.fetchall())
    with admin(os.environ["MYSQL_HOST"], os.environ["MYSQL_PORT"], "root",
               os.environ["MYSQL_ROOT_PASSWORD"]) as connection, connection.cursor() as cursor:
        cursor.execute(f"CREATE DATABASE IF NOT EXISTS {scenario} CHARACTER SET utf8mb4")
        cursor.execute(f"GRANT SELECT, INSERT, UPDATE, CREATE, REFERENCES ON {scenario}.* TO %s@'%%'",
                       (os.environ["REPLAY_USER"],))
    expected = sum(
        row["order_status"] == "delivered" and
        all(times) and tuple(sorted(times)) == times
        for _, row in records("orders")
        for times in [(row["order_purchase_timestamp"], row["order_approved_at"],
                       row["order_delivered_carrier_date"], row["order_delivered_customer_date"])]
    )
    os.environ["MYSQL_DATABASE"] = scenario
    try:
        with replay.connect() as connection, connection.cursor() as cursor:
            replay.init(connection)
            paused = replay.write_unit(connection, "lifecycle", run_id, scenario, DATASETS, 500, 1)
            final = replay.write_unit(connection, "lifecycle", run_id, scenario, DATASETS, 1000)
            repeated = replay.write_unit(connection, "lifecycle", run_id, scenario, DATASETS, 1000)
            cursor.execute("""SELECT m.milestone,e.operation,COUNT(*) FROM replay_lifecycle_event m
                JOIN replay_event e USING (event_id)
                WHERE e.run_id=%s AND e.scenario_id=%s AND e.provenance='olist_reconstructed'
                GROUP BY m.milestone,e.operation""", (run_id, scenario))
            milestones = {f"{stage}:{action}": count for stage, action, count in cursor.fetchall()}
            cursor.execute("""SELECT COUNT(*) FROM orders WHERE order_status='delivered'
                AND order_purchase_timestamp<=order_approved_at
                AND order_approved_at<=order_delivered_carrier_date
                AND order_delivered_carrier_date<=order_delivered_customer_date""")
            delivered, = cursor.fetchone()
            cursor.execute("SELECT COUNT(*) FROM orders")
            orders, = cursor.fetchone()
            cursor.execute("""SELECT COUNT(*) FROM (
                SELECT e.source_record FROM replay_event e JOIN replay_lifecycle_event m USING (event_id)
                WHERE e.run_id=%s GROUP BY e.source_record
                HAVING COUNT(*)<>4 OR
                    MAX(CASE WHEN m.milestone='created' THEN source_business_time END) >
                    MAX(CASE WHEN m.milestone='approved' THEN source_business_time END) OR
                    MAX(CASE WHEN m.milestone='approved' THEN source_business_time END) >
                    MAX(CASE WHEN m.milestone='shipped' THEN source_business_time END) OR
                    MAX(CASE WHEN m.milestone='shipped' THEN source_business_time END) >
                    MAX(CASE WHEN m.milestone='delivered' THEN source_business_time END)
                ) AS invalid""", (run_id,))
            invalid, = cursor.fetchone()
    finally:
        os.environ["MYSQL_DATABASE"] = business
    with replay.connect() as source, source.cursor() as query:
        query.execute("SELECT order_status,COUNT(*) FROM orders GROUP BY order_status")
        unchanged = dict(query.fetchall()) == baseline
    expected_milestones = dict.fromkeys(("created:INSERT", "approved:UPDATE", "shipped:UPDATE", "delivered:UPDATE"),
                                      expected)
    passed = (unchanged and milestones == expected_milestones and not invalid and delivered == orders == expected
              and final == repeated and final["complete"] and final["records_written"] == expected * 4)
    print(json.dumps({"status": "PASS" if passed else "FAILED", "scenario": scenario,
                      "after_first_invocation": paused, "completed": final, "repeat": repeated,
                      "expected_orders": expected, "final_orders": orders, "milestones": milestones,
                      "invalid_lifecycles": invalid, "original_status_counts_unchanged": unchanged}, indent=2))
    if not passed:
        raise SystemExit(20)


if __name__ == "__main__":
    main()
