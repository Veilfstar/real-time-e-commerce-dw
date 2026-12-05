"""Recompute and publish the geography dimension from a reconciled C-batch snapshot."""
import argparse
import hashlib
import json
import os

from . import acceptance, boundaries, control, warehouse
from .flink import Flink
from .model import MODELS
from .quality_reconciliation import GEOGRAPHY, geography_check, latest_snapshot, pinned


def repair(boundary, run_id):
    if not os.environ["DORIS_DATABASE"].endswith("_test") or not os.environ["MYSQL_DATABASE"].endswith("_test"):
        raise ValueError("Use the isolated, reconciled test namespace")
    ids = boundaries.snapshots(boundary, "C")
    originals = acceptance.validate_lake("C", ids)
    if originals["differences"]:
        raise boundaries.PendingBoundary("PENDING_BOUNDARY: C-batch ODS no longer reconciles")
    token = hashlib.sha256(run_id.encode()).hexdigest()[:14]
    stage = f"staging.geo_repair_{token}"
    tag = f"before_geo_repair_{token}"
    model = MODELS[GEOGRAPHY]
    flink = Flink()
    snapshots = {"ods." + name: value for name, value in ids.items()}
    with (control.connect() as connection, connection.cursor() as cursor,
          control.lock(cursor, model.name), control.lock(cursor, "maintenance:" + GEOGRAPHY),
          flink.session() as session):
        if any(row["name"].startswith(f"ecommerce:{model.name}:") and row["state"] not in control.TERMINAL
               for row in flink.overview()):
            raise RuntimeError("A geography writer is already active")
        for sql in warehouse.catalog() + ["SET 'execution.runtime-mode' = 'batch'",
                                          "SET 'table.dynamic-table-options.enabled' = 'true'"]:
            flink.sql(session, sql)
        previous = latest_snapshot(flink, session, GEOGRAPHY)
        if previous is None:
            raise RuntimeError("The existing geography snapshot is required for rollback")
        snapshots[GEOGRAPHY] = previous
        current = geography_check(flink, session, snapshots, originals)
        if current["status"] == "PASS":
            return {"run_id": run_id, "boundary": boundary, "status": "ALREADY_CURRENT", "validation": current}
        source = "ods.ods_geolocation"
        transform = model.select.replace(source, pinned(source, snapshots))
        flink.sql(session, warehouse.paimon(stage, model.columns, model.key, "none").replace(
            "CREATE TABLE IF NOT EXISTS", "CREATE TABLE", 1))
        build = flink.sql(session, f"INSERT OVERWRITE {stage} {transform}")["job_id"]
        flink.wait_finished(build, 300)
        snapshots[stage] = latest_snapshot(flink, session, stage)
        staged = geography_check(flink, session, snapshots, originals, dimension=stage)
        if staged["status"] != "PASS" or latest_snapshot(flink, session, GEOGRAPHY) != previous:
            raise RuntimeError("Geography staging verification failed or the original snapshot changed")
        flink.sql(session, f"CALL sys.create_tag('{GEOGRAPHY}', '{tag}', CAST({previous} AS BIGINT))")
        publish = flink.sql(session, f"INSERT OVERWRITE {GEOGRAPHY} SELECT * FROM {pinned(stage, snapshots)}")["job_id"]
        flink.wait_finished(publish, 300)
        snapshots[GEOGRAPHY] = latest_snapshot(flink, session, GEOGRAPHY)
        verified = geography_check(flink, session, snapshots, originals)
        if verified["status"] != "PASS" or verified["evidence"]["matched_orders"] != staged["evidence"]["matched_orders"]:
            raise RuntimeError(f"Geography publication did not reconcile. Prior snapshot is protected by {tag}")
        return {"run_id": run_id, "boundary": boundary, "status": "REPAIRED",
                "old_snapshot": previous, "rollback_tag": tag,
                "stage_job": build, "publish_job": publish, "validation": verified}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--boundary", required=True)
    parser.add_argument("--run-id", required=True)
    args = parser.parse_args()
    print(json.dumps(repair(args.boundary, args.run_id), indent=2))
