"""Execute versioned quality rules on reconciled Paimon snapshots or live observations."""
import json
import os
from collections.abc import Callable
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import timezone
from urllib.parse import quote, urlencode

from . import acceptance, boundaries, control, metadata, quality_reconciliation, semantic, warehouse
from .flink import Flink
from .source import TABLES, records
from .warehouse import identifier


@dataclass(frozen=True)
class Rule:
    id: str
    asset: str
    batch: str
    condition: str
    severity: str = "critical"
    join: str = ""
    version: int = 1
    aggregate_query: Callable[[Callable[[str], str]], str] | None = None


def payment_amount_query(relation):
    payments = relation("ods.ods_trade_payment")
    items = relation("ods.ods_trade_order_item")
    orders = relation("ods.ods_trade_order")
    return f"""WITH paid AS (
          SELECT order_id, SUM(payment_value) AS amount FROM {payments} GROUP BY order_id
        ), invoiced AS (
          SELECT order_id, SUM(price + freight_value) AS amount FROM {items} GROUP BY order_id
        )
        SELECT COUNT(*) AS checked,
          COUNT(CASE WHEN ABS(paid.amount - invoiced.amount) > 0.01 THEN 1 END) AS failed
        FROM paid INNER JOIN invoiced ON paid.order_id = invoiced.order_id
        INNER JOIN {orders} AS o ON paid.order_id = o.order_id"""


def geography_duplicates_query(relation):
    geography = relation("ods.ods_geolocation")
    return f"""SELECT COALESCE(SUM(copies), 0) AS checked,
          COALESCE(SUM(copies - 1), 0) AS failed
        FROM (SELECT COUNT(*) AS copies FROM {geography}
              GROUP BY geolocation_zip_code_prefix, geolocation_lat, geolocation_lng,
                       geolocation_city, geolocation_state) AS exact_source_rows"""


RULES = (
    Rule("Q01", "ods.ods_trade_order", "A", "x.order_id IS NULL OR x.order_id=''"),
    Rule("Q04", "ods.ods_trade_order_item", "A", "x.price IS NULL OR x.price<0"),
    Rule("Q05", "ods.ods_trade_order_item", "A", "x.freight_value IS NULL OR x.freight_value<0"),
    Rule("Q06", "ods.ods_trade_order", "A", """x.order_status IS NULL OR x.order_status NOT IN
         ('created','approved','invoiced','processing','shipped','delivered','unavailable','canceled')"""),
    Rule("Q07", "ods.ods_trade_order_item", "A", "y.order_id IS NULL",
         join="ods.ods_trade_order|order_id|order_id"),
    Rule("Q08", "ods.ods_trade_order_item", "A", "y.product_id IS NULL", "warning",
         "ods.ods_product|product_id|product_id"),
    Rule("Q09", "ods.ods_trade_order_item", "A", "y.seller_id IS NULL", "warning",
         "ods.ods_seller|seller_id|seller_id"),
    Rule("Q10", "ods.ods_trade_order", "A", "y.customer_id IS NULL",
         join="ods.ods_customer|customer_id|customer_id"),
    Rule("Q11", "ods.ods_product", "A", "x.product_category_name IS NULL OR x.product_category_name=''", "warning"),
    Rule("Q16", "ods.ods_trade_order", "A", "y.order_id IS NULL", "warning",
         "ods.ods_trade_order_item|order_id|order_id"),
    Rule("Q18", "ods.ods_trade_payment", "B", "y.order_id IS NULL",
         join="ods.ods_trade_order|order_id|order_id"),
    Rule("Q19", "ods.ods_trade_payment", "B", """x.payment_value IS NULL OR x.payment_value<0
        OR x.payment_type IS NULL OR x.payment_type NOT IN ('boleto','credit_card','debit_card','voucher','not_defined')""",
         "warning"),
    Rule("Q20", "ods.ods_trade_payment", "B", "", "warning", aggregate_query=payment_amount_query),
    Rule("Q21", "ods.ods_trade_order", "B",
         "x.order_status='delivered' AND x.order_delivered_customer_date IS NULL", "warning"),
    Rule("Q22", "ods.ods_trade_order", "B", "x.order_delivered_carrier_date<x.order_approved_at", "warning"),
    Rule("Q23", "ods.ods_trade_order", "B", "x.order_delivered_customer_date<x.order_delivered_carrier_date", "warning"),
    Rule("Q25", "ods.ods_review", "C", "x.review_score IS NULL OR x.review_score NOT BETWEEN 1 AND 5"),
    Rule("Q26", "ods.ods_geolocation", "C", "", "warning", aggregate_query=geography_duplicates_query),
)

DDL = """CREATE TABLE IF NOT EXISTS quality_result (
    run_id VARCHAR(64) NOT NULL, rule_id VARCHAR(8) NOT NULL, rule_version INT NOT NULL,
    asset VARCHAR(160) NOT NULL, boundary_id VARCHAR(160) NOT NULL,
    checked_count BIGINT NOT NULL, failed_count BIGINT NOT NULL,
    status VARCHAR(16) NOT NULL, recorded_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (run_id, rule_id)
) ENGINE=InnoDB"""

EVIDENCE_DDL = """CREATE TABLE IF NOT EXISTS quality_rule_evidence (
    run_id VARCHAR(64) NOT NULL, rule_id VARCHAR(8) NOT NULL,
    details JSON NOT NULL, PRIMARY KEY (run_id, rule_id)
) ENGINE=InnoDB"""

INCIDENT_DDL = """CREATE TABLE IF NOT EXISTS quality_incident (
    id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
    asset VARCHAR(160) NOT NULL, rule_id VARCHAR(8) NOT NULL, rule_version INT NOT NULL,
    scope VARCHAR(32) NOT NULL, open_marker TINYINT NULL DEFAULT 1,
    first_run VARCHAR(64) NOT NULL, last_failed_run VARCHAR(64) NOT NULL,
    first_seen TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    last_seen TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    closed_at TIMESTAMP(6), closed_by VARCHAR(128), resolution_run VARCHAR(64), resolution VARCHAR(500),
    UNIQUE KEY one_open_incident (asset,rule_id,rule_version,scope,open_marker)
) ENGINE=InnoDB"""


def rule_query(rule, relation):
    if rule.aggregate_query:
        return rule.aggregate_query(relation)
    sql = f"""SELECT COUNT(*) AS checked, COUNT(CASE WHEN {rule.condition} THEN 1 END) AS failed
        FROM {relation(rule.asset)} AS x"""
    if rule.join:
        right_asset, left, right = rule.join.split("|")
        sql += f" LEFT JOIN (SELECT DISTINCT {right} FROM {relation(right_asset)}) AS y ON x.{left}=y.{right}"
    return sql


def snapshot_queries(rules, boundary_id, batch):
    mapping = boundaries.snapshots(boundary_id, batch)

    def relation(asset):
        layer, name = asset.split(".")
        snapshot = mapping.get(name)
        if type(snapshot) is not int or snapshot < 1:
            raise boundaries.PendingBoundary(f"PENDING_BOUNDARY: no fixed snapshot for {asset}")
        return f"{layer}.{name} /*+ OPTIONS('scan.snapshot-id' = '{snapshot}') */"

    statements = [rule_query(rule, relation) for rule in rules]
    flink = Flink()
    with flink.session() as session:
        for statement in warehouse.catalog() + ["SET 'execution.runtime-mode' = 'batch'",
                                                "SET 'table.dynamic-table-options.enabled' = 'true'"]:
            flink.sql(session, statement)
        for name, snapshot in mapping.items():
            name = identifier(name)
            if type(snapshot) is not int or snapshot < 1:
                raise boundaries.PendingBoundary(f"PENDING_BOUNDARY: invalid snapshot for ods.{name}")
            rows = flink.sql(session, f"SELECT snapshot_id FROM ods.`{name}$snapshots` WHERE snapshot_id={snapshot}")["rows"]
            if not rows:
                raise boundaries.PendingBoundary(f"PENDING_BOUNDARY: snapshot {snapshot} unavailable for ods.{name}")
        return [flink.sql(session, statement)["rows"][0] for statement in statements]


def live_queries(rules):
    catalog = identifier(os.environ["DORIS_EXTERNAL_CATALOG"])
    counts = []
    with semantic.connect() as doris, doris.cursor() as query:
        for rule in rules:
            query.execute(rule_query(rule, lambda asset: f"{catalog}.{asset}"))
            result = query.fetchone()
            counts.append((result["checked"], result["failed"]))
    return counts

def source_unique(table, rule):
    seen = set()
    failed = checked = 0
    spec = TABLES[table]
    for checked, row in records(table):
        key = tuple(row[column] for column in spec["key"])
        failed += key in seen
        seen.add(key)
    return {"rule_id": rule, "version": 1, "asset": "ods." + spec["asset"],
            "checked": checked, "failed": failed, "status": "FAIL" if failed else "PASS"}


def uniqueness_rules(batch):
    checks = [("orders", "Q02"), ("order_items", "Q03")]
    if batch >= "B":
        checks.append(("order_payments", "Q17"))
    if batch >= "C":
        checks.append(("reviews", "Q24"))
    return checks


def scan(run_id, boundary_id, batch, observed=False):
    if observed != boundary_id.startswith("observed:"):
        raise ValueError("Live observations require --observed and an observed: boundary label")
    rules = [rule for rule in RULES if rule.batch <= batch]
    counts = live_queries(rules) if observed else snapshot_queries(rules, boundary_id, batch)
    results = [source_unique(table, rule) for table, rule in uniqueness_rules(batch)]
    for rule, (checked, failed) in zip(rules, counts, strict=True):
        results.append({"rule_id": rule.id, "version": rule.version, "asset": rule.asset,
                        "checked": checked, "failed": failed,
                        "status": ("FAIL" if rule.severity == "critical" else "WARN") if failed else "PASS"})
    if not observed:
        snapshots = boundaries.snapshots(boundary_id, batch)
        reconciled = acceptance.validate_lake(batch, snapshots)
        checked = len(reconciled["snapshot_ids"]) + len(reconciled["metrics"])
        failed = len(reconciled["differences"])
        results.append({"rule_id": "Q12", "version": 1, "asset": "ods.ods_trade_order",
                        "checked": checked, "failed": failed, "status": "FAIL" if failed else "PASS",
                        "evidence": reconciled})
        results.extend(quality_reconciliation.scan(batch, snapshots, reconciled))
    persist(run_id, boundary_id, results)
    return results


def persist(run_id, boundary_id, results):
    if not 0 < len(run_id) <= 64 or not 0 < len(boundary_id) <= 160:
        raise ValueError("Invalid quality run or boundary identifier")
    with control.connect() as mysql, mysql.cursor() as cursor:
        cursor.execute(DDL)
        cursor.execute(INCIDENT_DDL)
        cursor.execute(EVIDENCE_DDL)
        with control.lock(cursor, "quality:full-scan"), transaction(mysql):
            cursor.execute("SELECT boundary_id FROM quality_result WHERE run_id=%s LIMIT 1", (run_id,))
            previous = cursor.fetchone()
            if previous and previous["boundary_id"] != boundary_id:
                raise ValueError("Quality run ID already refers to another boundary")
            cursor.executemany("""INSERT INTO quality_result
                (run_id,rule_id,rule_version,asset,boundary_id,checked_count,failed_count,status)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s)
                ON DUPLICATE KEY UPDATE checked_count=VALUES(checked_count),failed_count=VALUES(failed_count),
                  status=VALUES(status),recorded_at=CURRENT_TIMESTAMP(6)""",
                [(run_id, r["rule_id"], r["version"], r["asset"], boundary_id, r["checked"], r["failed"], r["status"])
                 for r in results])
            evidence = [(run_id, r["rule_id"], json.dumps(r["evidence"])) for r in results if "evidence" in r]
            if evidence:
                cursor.executemany("""INSERT INTO quality_rule_evidence (run_id,rule_id,details)
                    VALUES (%s,%s,%s) ON DUPLICATE KEY UPDATE details=VALUES(details)""", evidence)
            failures = [(result["asset"], result["rule_id"], result["version"], run_id, run_id)
                        for result in results if result["status"] == "FAIL"]
            if failures:
                cursor.executemany("""INSERT INTO quality_incident
                    (asset,rule_id,rule_version,scope,first_run,last_failed_run) VALUES (%s,%s,%s,'full-scan',%s,%s)
                    ON DUPLICATE KEY UPDATE last_failed_run=VALUES(last_failed_run),last_seen=CURRENT_TIMESTAMP(6)""",
                    failures)


@contextmanager
def transaction(connection):
    connection.begin()
    try:
        yield
        connection.commit()
    except BaseException:
        connection.rollback()
        raise


def close_incident(incident_id, run_id, operator, resolution):
    if not 0 < len(operator.strip()) <= 128 or not 0 < len(resolution.strip()) <= 500:
        raise ValueError("Operator and resolution are required")
    with control.connect() as mysql, mysql.cursor() as cursor, control.lock(cursor, "quality:full-scan"):
        cursor.execute("SELECT * FROM quality_incident WHERE id=%s", (incident_id,))
        incident = cursor.fetchone()
        if not incident:
            raise ValueError("Unknown quality incident")
        if incident["open_marker"] is None:
            if (incident["resolution_run"], incident["closed_by"], incident["resolution"]) == (run_id, operator, resolution):
                return {"incident_id": incident_id, "status": "CLOSED", "resolution_run": run_id}
            raise ValueError("Quality incident is already closed")
        cursor.execute("""SELECT id FROM quality_incident WHERE id=%s AND EXISTS (
            SELECT 1 FROM quality_result r WHERE r.run_id=%s AND r.rule_id=quality_incident.rule_id
            AND r.rule_version=quality_incident.rule_version AND r.asset=quality_incident.asset
            AND r.run_id<>quality_incident.last_failed_run
            AND r.boundary_id NOT LIKE 'observed:%%'
            AND r.status='PASS' AND r.failed_count=0 AND r.checked_count>0
            AND r.recorded_at>quality_incident.last_seen)""", (incident_id, run_id))
        if not cursor.fetchone():
            raise ValueError("Closure requires a newer passing result for the same asset and rule version")
        cursor.execute("""UPDATE quality_incident SET open_marker=NULL,closed_at=CURRENT_TIMESTAMP(6),
            closed_by=%s,resolution_run=%s,resolution=%s WHERE id=%s""", (operator, run_id, resolution, incident_id))
    return {"incident_id": incident_id, "status": "CLOSED", "resolution_run": run_id}


def recorded_results(run_id):
    with control.connect() as connection, connection.cursor() as cursor:
        cursor.execute(EVIDENCE_DDL)
        cursor.execute("""SELECT r.*, e.details AS evidence FROM quality_result r
            LEFT JOIN quality_rule_evidence e ON e.run_id=r.run_id AND e.rule_id=r.rule_id
            WHERE r.run_id=%s ORDER BY r.rule_id""", (run_id,))
        rows = cursor.fetchall()
    if not rows:
        raise ValueError("No quality results for the requested run")
    return rows


def publish(run_id):
    rows = recorded_results(run_id)
    prefix = os.environ["OPENMETADATA_LAKE_DB_FQN"]
    definition = metadata.publish_request("dataQuality/testDefinitions", {
        "name": "olistObservedRows", "entityType": "TABLE", "testPlatforms": ["OpenMetadata"],
        "description": "Row checks executed in the Olist platform against the recorded data boundary.",
    })["fullyQualifiedName"]
    for row in rows:
        entity = f"{prefix}.{row['asset']}"
        case_info = metadata.publish_request("dataQuality/testCases", {
            "name": row["rule_id"], "entityLink": f"<#E::table::{entity}>", "testDefinition": definition,
        })
        case = quote(case_info["fullyQualifiedName"], safe="")
        observed = row["recorded_at"].replace(tzinfo=timezone.utc)
        timestamp = int(observed.timestamp() * 1000)
        path = f"dataQuality/testCases/testCaseResults/{case}"
        payload = {
            "timestamp": timestamp,
            "testCaseStatus": "Success" if row["status"] == "PASS" else "Failed",
            "result": f"{row['status']}: {row['failed_count']}/{row['checked_count']} "
                      f"at boundary {row['boundary_id']}",
            "testResultValue": [{"name": "failed", "value": str(row["failed_count"])}],
        }
        metadata.publish_request(path, payload, method="POST")
        query = urlencode({"startTs": timestamp - 1, "endTs": timestamp + 1})
        saved = metadata.publish_request(path + "?" + query, None, method="GET")["data"]
        if not any(all(result.get(key) == payload[key] for key in ("timestamp", "testCaseStatus", "result"))
                   for result in saved):
            raise RuntimeError(f"{row['rule_id']}: OpenMetadata result differs from the recorded quality evidence")
    return {"run_id": run_id, "published_rules": len(rows), "verified_readbacks": len(rows)}


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--boundary", help="Recorded input boundary identifier")
    parser.add_argument("--observed", action="store_true", help="Run a live observation with an observed: label")
    parser.add_argument("--batch", choices=("A", "B", "C"), default="A")
    operations = parser.add_mutually_exclusive_group()
    operations.add_argument("--publish", action="store_true")
    operations.add_argument("--record", action="store_true", help="Persist findings for a later gate task")
    operations.add_argument("--gate", action="store_true", help="Reject a persisted run with critical failures")
    parser.add_argument("--require-reconciled", action="store_true", help="Require all rules and a recorded boundary at the gate")
    operations.add_argument("--close-incident", type=int)
    parser.add_argument("--operator", default="")
    parser.add_argument("--resolution", default="")
    args = parser.parse_args()
    if args.require_reconciled and not args.gate:
        parser.error("--require-reconciled requires --gate")
    if args.close_incident is not None:
        print(json.dumps(close_incident(args.close_incident, args.run_id, args.operator, args.resolution), indent=2))
        raise SystemExit(0)
    if args.publish:
        print(json.dumps(publish(args.run_id), indent=2))
        raise SystemExit(0)
    if args.gate:
        rows = recorded_results(args.run_id)
        if any(row["boundary_id"].startswith("observed:") for row in rows):
            raise SystemExit("PENDING_BOUNDARY: live observations cannot pass a quality gate")
        if args.require_reconciled:
            references = {row["boundary_id"] for row in rows}
            evidence_rules = {"Q12", "Q13", "Q14", "Q15"} | ({"Q27"} if args.batch == "C" else set())
            expected_rules = evidence_rules | {rule.id for rule in RULES if rule.batch <= args.batch} | {
                rule_id for _, rule_id in uniqueness_rules(args.batch)
            }
            if (len(references) != 1 or {row["rule_id"] for row in rows} != expected_rules
                    or any(row["rule_id"] in evidence_rules and not row["evidence"] for row in rows)):
                raise SystemExit("PENDING_BOUNDARY: incomplete rule results for this batch")
            try:
                boundaries.snapshots(references.pop(), args.batch)
            except boundaries.PendingBoundary as error:
                raise SystemExit(str(error)) from None
        failed = [row["rule_id"] for row in rows if row["status"] == "FAIL"]
        print(json.dumps({"run_id": args.run_id, "critical_failures": failed}, indent=2))
        raise SystemExit(20 if failed else 0)
    if not args.boundary:
        parser.error("--boundary is required to scan")
    try:
        results = scan(args.run_id, args.boundary, args.batch, observed=args.observed)
    except boundaries.PendingBoundary as error:
        print(json.dumps({"status": "PENDING_BOUNDARY", "reason": str(error)}, indent=2))
        raise SystemExit(12)
    print(json.dumps(results, indent=2))
    if not args.record and any(row["status"] == "FAIL" for row in results):
        raise SystemExit(20)
