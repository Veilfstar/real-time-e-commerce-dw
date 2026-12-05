"""Persist a reconciled original-replay boundary for repeatable audit runs."""
import argparse
import hashlib
import json
import time

from . import acceptance, control, reconcile_source
from .audit import EXPECTED
from .replay import connect as source_connect

DDL = """CREATE TABLE IF NOT EXISTS data_boundary (
    id CHAR(64) NOT NULL PRIMARY KEY, batch CHAR(1) NOT NULL, replay_run_id VARCHAR(64) NOT NULL,
    snapshot_map JSON NOT NULL, replay_markers JSON NOT NULL, created_at TIMESTAMP(6) DEFAULT CURRENT_TIMESTAMP(6)
) ENGINE=InnoDB"""


class PendingBoundary(RuntimeError):
    pass


def snapshots(boundary_id, batch):
    with control.connect() as connection, connection.cursor() as cursor:
        cursor.execute(DDL)
        cursor.execute("SELECT batch,snapshot_map FROM data_boundary WHERE id=%s", (boundary_id,))
        boundary = cursor.fetchone()
    if not boundary or boundary["batch"] != batch:
        raise PendingBoundary("PENDING_BOUNDARY: missing reconciled replay boundary for this batch")
    return json.loads(boundary["snapshot_map"])


def source_markers(run_id):
    with source_connect() as source, source.cursor() as cursor:
        cursor.execute("""SELECT unit,committed_units,records_written
                          FROM replay_progress WHERE run_id=%s ORDER BY unit""", (run_id,))
        return {unit: [committed, written] for unit, committed, written in cursor.fetchall()}


def resolve(batch, run_id):
    markers = source_markers(run_id)
    counts = json.loads(EXPECTED.read_text(encoding="utf-8"))["counts"]
    names = {"customers", "category_translation", "products", "sellers"}
    if batch >= "B":
        names.add("order_payments")
    if batch >= "C":
        names.update(("reviews", "geolocation"))
    expected = {name: [counts[name], counts[name]] for name in names}
    expected["trade"] = [counts["orders"], counts["orders"] + counts["order_items"]]
    if any(markers.get(name) != total for name, total in expected.items()):
        raise PendingBoundary("PENDING_BOUNDARY: original replay markers are incomplete")
    source = reconcile_source.reconcile(batch)
    lake = acceptance.validate_lake(batch)
    ending_markers = source_markers(run_id)
    if source["differences"] or lake["differences"] or markers != ending_markers:
        raise PendingBoundary("PENDING_BOUNDARY: replay and Paimon differ")
    payload = {"batch": batch, "run_id": run_id, "snapshot_map": lake["snapshot_ids"], "replay_markers": markers}
    key = hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()
    with control.connect() as connection, connection.cursor() as cursor:
        cursor.execute(DDL)
        cursor.execute("""INSERT INTO data_boundary (id,batch,replay_run_id,snapshot_map,replay_markers)
                         VALUES (%s,%s,%s,%s,%s) ON DUPLICATE KEY UPDATE id=id""",
                       (key, batch, run_id, json.dumps(payload["snapshot_map"]), json.dumps(markers)))
    return {"boundary_id": key, **payload, "lake_metrics": lake["metrics"]}


def wait_for_boundary(batch, run_id, timeout):
    deadline = time.monotonic() + timeout
    while True:
        try:
            return resolve(batch, run_id)
        except PendingBoundary:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise
            time.sleep(min(5, remaining))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--batch", choices=("A", "B", "C"), default="A")
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--wait-seconds", type=int, default=0)
    args = parser.parse_args()
    if args.wait_seconds < 0:
        parser.error("Wait seconds cannot be negative")
    try:
        print(json.dumps(wait_for_boundary(args.batch, args.run_id, args.wait_seconds), indent=2))
    except PendingBoundary as error:
        print(json.dumps({"status": "PENDING_BOUNDARY", "reason": str(error)}, indent=2))
        raise SystemExit(12)
