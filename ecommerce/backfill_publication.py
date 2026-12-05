"""Approve and audit isolated backfill generation switches."""
import hashlib
import json
import os

from . import backfill, control, cutover, release, warehouse


DDL = """CREATE TABLE IF NOT EXISTS backfill_publication (
    id VARCHAR(64) NOT NULL PRIMARY KEY, run_id VARCHAR(64) NOT NULL,
    scenario VARCHAR(64) NOT NULL UNIQUE, manifest_sha CHAR(64) NOT NULL,
    boundary_sha CHAR(64) NOT NULL, approved_by VARCHAR(128) NOT NULL,
    executed_by VARCHAR(128), status VARCHAR(32) NOT NULL, evidence JSON,
    approved_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    finished_at TIMESTAMP(6) NULL
) ENGINE=InnoDB"""


def staged_boundary(cursor, run_id):
    cursor.execute("SELECT * FROM backfill_run WHERE id=%s AND status='VALIDATED'", (run_id,))
    row = cursor.fetchone()
    if not row:
        raise ValueError("BACKFILL_NOT_VALIDATED")
    evidence = json.loads(row["evidence"])
    target = evidence.get("target_asset", backfill.TARGET)
    if target not in backfill.SWITCH_TARGETS:
        raise ValueError("BACKFILL_PUBLICATION_TARGET_UNSUPPORTED")
    if (not evidence.get("reconciled_days") or evidence.get("days_with_differences") != []
            or not evidence.get("expected") or evidence["expected"] != evidence.get("actual")
            or evidence.get("snapshot_id") != row["snapshot_id"]
            or evidence.get("staging_asset") != row["staging_asset"] or evidence.get("job_id") != row["job_id"]):
        raise ValueError("BACKFILL_EVIDENCE_MISMATCH")
    boundary = {key: row[key] for key in ("date_start", "date_end", "snapshot_id", "staging_asset", "job_id")}
    canonical = json.dumps([boundary, evidence], sort_keys=True, separators=(",", ":"), default=str).encode()
    return target, hashlib.sha256(canonical).hexdigest()


def approval_record(cursor, approval_id):
    cursor.execute("SELECT * FROM backfill_publication WHERE id=%s", (approval_id,))
    row = cursor.fetchone()
    if row and row.get("evidence"):
        row["evidence"] = json.loads(row["evidence"])
    return row


def check_environment(scenario):
    if (not os.environ["MYSQL_DATABASE"].endswith("_test") or not os.environ["DORIS_DATABASE"].endswith("_test")
            or len(scenario) > 64 or not scenario.endswith("_scenario")):
        raise ValueError("ISOLATED_SCENARIO_REQUIRED")
    warehouse.identifier(scenario)


def approve(approval_id, run_id, scenario, manifest_sha, principal):
    check_environment(scenario)
    with control.connect() as connection, connection.cursor() as cursor:
        cursor.execute(DDL)
        cursor.execute(backfill.DDL)
        with (control.lock(cursor, f"backfill-scenario:{scenario}"),
              control.lock(cursor, f"backfill-publication:{approval_id.casefold()}")):
            target, boundary = staged_boundary(cursor, run_id)
            release.verify(None, manifest_sha, job_key=backfill.MODELS[target].name, rehearsal=True)
            previous = approval_record(cursor, approval_id)
            if previous:
                keys = ("run_id", "scenario", "manifest_sha", "boundary_sha", "approved_by")
                if tuple(previous[key] for key in keys) != (run_id, scenario, manifest_sha, boundary, principal):
                    raise ValueError("BACKFILL_APPROVAL_ID_CONFLICT")
                return previous
            cursor.execute("SELECT id FROM backfill_publication WHERE scenario=%s", (scenario,))
            if cursor.fetchone():
                raise ValueError("BACKFILL_SCENARIO_ALREADY_RESERVED")
            cursor.execute("""INSERT INTO backfill_publication
                (id,run_id,scenario,manifest_sha,boundary_sha,approved_by,status)
                VALUES (%s,%s,%s,%s,%s,%s,'APPROVED')""",
                           (approval_id, run_id, scenario, manifest_sha, boundary, principal))
            return approval_record(cursor, approval_id)


def publish(approval_id, run_id, principal):
    with control.connect() as connection, connection.cursor() as cursor:
        cursor.execute(DDL)
        with control.lock(cursor, f"backfill-publication:{approval_id.casefold()}"):
            record = approval_record(cursor, approval_id)
            if not record or record["run_id"] != run_id:
                raise ValueError("BACKFILL_APPROVAL_REQUIRED")
            if record["approved_by"] == principal:
                raise ValueError("BACKFILL_DISTINCT_OPERATOR_REQUIRED")
            check_environment(record["scenario"])
            if record["executed_by"] and record["executed_by"] != principal:
                raise ValueError("BACKFILL_PUBLICATION_ALREADY_CLAIMED")
            if record["status"] == "ROLLED_BACK":
                return record
            if record["status"] != "APPROVED":
                raise ValueError("BACKFILL_PUBLICATION_REQUIRES_INSPECTION")
            target, boundary = staged_boundary(cursor, run_id)
            if boundary != record["boundary_sha"]:
                raise ValueError("BACKFILL_BOUNDARY_CHANGED")
            release.verify(None, record["manifest_sha"], job_key=backfill.MODELS[target].name, rehearsal=True)
            cursor.execute("UPDATE backfill_publication SET status='EXECUTING',executed_by=%s WHERE id=%s",
                           (principal, approval_id))
            try:
                result = cutover.rehearse(run_id, record["scenario"])
            except Exception as error:
                cursor.execute("""UPDATE backfill_publication SET status='FAILED',finished_at=UTC_TIMESTAMP(6),evidence=%s
                                   WHERE id=%s""", (json.dumps({"error_type": type(error).__name__}), approval_id))
                raise
            cursor.execute("""UPDATE backfill_publication SET status='ROLLED_BACK',finished_at=UTC_TIMESTAMP(6),evidence=%s
                               WHERE id=%s""", (json.dumps(result), approval_id))
            return approval_record(cursor, approval_id)


def read(approval_id):
    with control.connect() as connection, connection.cursor() as cursor:
        cursor.execute(DDL)
        return approval_record(cursor, approval_id)
