"""Persistent single-writer control for Flink SQL jobs."""
import argparse
import hashlib
import json
import os
import re
import time
from contextlib import contextmanager

from . import warehouse
from .flink import Flink, FlinkError
from .model import MODELS
from .source import TABLES

TERMINAL = {"FINISHED", "FAILED", "CANCELED"}
DDL = (
    """CREATE TABLE IF NOT EXISTS job_instance (
        id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY, job_key VARCHAR(96) NOT NULL,
        release_version VARCHAR(64) NOT NULL, submission_token CHAR(32) NOT NULL UNIQUE,
        flink_job_id CHAR(32), status VARCHAR(32) NOT NULL, savepoint_uri TEXT,
        requested_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
        INDEX job_history (job_key,id)) ENGINE=InnoDB""",
    """CREATE TABLE IF NOT EXISTS active_job (
        job_key VARCHAR(96) NOT NULL PRIMARY KEY, instance_id BIGINT NOT NULL UNIQUE,
        FOREIGN KEY (instance_id) REFERENCES job_instance(id)) ENGINE=InnoDB""",
    """CREATE TABLE IF NOT EXISTS operation_audit (
        id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY, action VARCHAR(32) NOT NULL,
        job_key VARCHAR(96) NOT NULL, instance_id BIGINT, evidence VARCHAR(512),
        recorded_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)) ENGINE=InnoDB""",
)


def connect(*, database=None):
    import pymysql

    return pymysql.connect(host=os.getenv("MYSQL_HOST", "127.0.0.1"), port=int(os.getenv("MYSQL_PORT", "3306")),
                           database=database or os.environ["CONTROL_DATABASE"], user=os.environ["CONTROL_USER"],
                           password=os.environ["CONTROL_PASSWORD"], autocommit=True,
                           cursorclass=pymysql.cursors.DictCursor, read_timeout=45, write_timeout=45,
                           init_command="SET time_zone = '+00:00'")


def job_catalog(batch="C"):
    jobs = {f"cdc_{name}": (warehouse.cdc, name) for name, spec in TABLES.items() if spec["batch"] <= batch}
    jobs["cdc_replay_event"] = (warehouse.cdc, "replay_event")
    jobs.update({model.name: (warehouse.calculate, ref) for ref, model in MODELS.items() if model.batch <= batch})
    jobs.update({f"sync_{model.name}": (warehouse.sync, ref) for ref, model in MODELS.items()
                 if model.batch <= batch and model.layer == "dws"})
    return jobs


@contextmanager
def lock(cursor, key):
    lock_id = hashlib.sha256((os.environ["CONTROL_DATABASE"] + ":" + key).encode()).hexdigest()
    cursor.execute("SELECT GET_LOCK(%s,0) AS acquired", (lock_id,))
    if cursor.fetchone()["acquired"] != 1:
        raise RuntimeError("Job control lock busy")
    try:
        yield
    except BaseException as cause:
        try:
            cursor.execute("SELECT RELEASE_LOCK(%s)", (lock_id,))
        except Exception as error:
            cause.add_note(f"Lock cleanup also failed: {type(error).__name__}")
        raise
    else:
        cursor.execute("SELECT RELEASE_LOCK(%s)", (lock_id,))


def active(cursor, key):
    cursor.execute("""SELECT i.* FROM active_job a JOIN job_instance i ON i.id=a.instance_id
                      WHERE a.job_key=%s""", (key,))
    return cursor.fetchone()


def refresh(cursor, flink, instance):
    job_id = instance["flink_job_id"]
    if job_id is None:
        name = f"ecommerce:{instance['job_key']}:{instance['submission_token']}"
        jobs = [job for job in flink.overview() if job["name"] == name]
        if len(jobs) != 1:
            return instance
        job_id = jobs[0]["jid"]
    try:
        details = flink.status(job_id)
    except FlinkError as error:
        # Flink may evict completed jobs from its REST archive.
        if error.status == 404 and instance["status"] in TERMINAL:
            return instance
        raise
    cursor.execute("UPDATE job_instance SET flink_job_id=%s,status=%s WHERE id=%s",
                   (job_id, details["state"], instance["id"]))
    return {**instance, "flink_job_id": job_id, "status": details["state"]}


def require_archived_writer(flink, instance):
    job_id = instance["flink_job_id"]
    try:
        flink.status(job_id)
    except FlinkError as error:
        if error.status != 404:
            raise
    else:
        raise RuntimeError("Registered instance is still known to Flink")
    prefix = f"ecommerce:{instance['job_key']}:"
    if any(job["name"].startswith(prefix) and job["state"] not in TERMINAL for job in flink.overview()):
        raise RuntimeError("An active writer for this job still exists")


def archived_state_path(flink, instance, checkpoint, prior_savepoint=False):
    job_id = instance["flink_job_id"]
    root = os.environ["CHECKPOINT_URI"].rstrip("/")
    if not job_id or (not prior_savepoint and not re.fullmatch(re.escape(f"{root}/{job_id}/chk-") + r"[0-9]+", checkpoint)):
        raise ValueError("Checkpoint path does not belong to the registered Flink instance")
    require_archived_writer(flink, instance)
    return checkpoint


def ensure(connection, flink, key, release, request_id, restore=False, recover_checkpoint=False, archived_checkpoint=None,
           *, expected_instance=None, verified_offset=None, reuse_payment_input=False):
    jobs = job_catalog()
    if key not in jobs:
        raise ValueError("Unknown job")
    if not os.environ.get("DORIS_DATABASE", "").endswith("_test"):
        from .release import verify

        verify(None, release, job_key=key)
    fn, target = jobs[key]
    if verified_offset is not None:
        if (fn is not warehouse.cdc or target not in ("geolocation", "reviews", "order_payments")
                or not os.environ["MYSQL_DATABASE"].endswith("_test") or not os.environ["DORIS_DATABASE"].endswith("_test")
                or expected_instance is None or not verified_offset["matched"].get(target)
                or not restore or recover_checkpoint or archived_checkpoint):
            raise ValueError("Invalid local CDC alignment")
        statements = fn(target, offset=verified_offset)
    else:
        statements = fn(target)
    if (recover_checkpoint or archived_checkpoint) and not restore:
        raise ValueError("Checkpoint recovery requires restore mode")
    if recover_checkpoint and archived_checkpoint:
        raise ValueError("Select one checkpoint recovery mode")
    identity = f"{key}:{release}:{request_id}:{restore}"
    if recover_checkpoint:
        identity += ":checkpoint"
    if archived_checkpoint:
        identity += ":archived:" + archived_checkpoint
    token = hashlib.sha256(identity.encode()).hexdigest()[:32]
    with connection.cursor() as cursor, lock(cursor, key):
        cursor.execute("SELECT * FROM job_instance WHERE submission_token=%s", (token,))
        prior = cursor.fetchone()
        if prior:
            return refresh(cursor, flink, prior)
        old = active(cursor, key)
        if expected_instance is not None and (not old or old["id"] != expected_instance
                                              or old["status"] not in ("RUNNING", "FAILED", "CREATED",
                                                                       "INITIALIZING", "SUBMITTED", "RESTARTING")):
            raise RuntimeError("Recovery target changed after preflight")
        savepoint = None
        if verified_offset is not None:
            old = refresh(cursor, flink, old)
            if (old["status"] != "FAILED" or old["release_version"] != release
                    or any(j["state"] not in TERMINAL and j["name"].startswith(f"ecommerce:{key}:")
                           for j in flink.overview())):
                raise RuntimeError("CDC alignment requires a failed instance with no live writer")
        elif archived_checkpoint:
            if not old or old["release_version"] != release:
                raise RuntimeError("Checkpoint recovery requires the registered release")
            if reuse_payment_input:
                if (key != "dwd_trade_payment" or expected_instance is None or not restore
                        or not os.environ["DORIS_DATABASE"].endswith("_test")):
                    raise ValueError("Only local payment recovery can reuse the audited restore input")
                require_archived_writer(flink, old)
                cursor.execute("""SELECT evidence FROM operation_audit WHERE instance_id=%s AND action='restore-archived'
                                  ORDER BY id DESC LIMIT 1""", (old["id"],))
                if (cursor.fetchone() or {}).get("evidence") != archived_checkpoint:
                    raise RuntimeError("Restore input differs from the active instance audit")
            elif expected_instance is not None and old["flink_job_id"] != archived_checkpoint.split("/")[-2]:
                old = refresh(cursor, flink, old)
                if old["status"] != "FAILED":
                    raise RuntimeError("Previous checkpoint requires a confirmed failed attempt")
            savepoint_root = os.environ["SAVEPOINT_URI"].rstrip("/")
            prior_savepoint = bool(re.fullmatch(re.escape(savepoint_root) + r"/savepoint-[0-9a-f]+-[0-9a-f]+",
                                                archived_checkpoint))
            if prior_savepoint:
                cursor.execute("""SELECT id FROM job_instance WHERE job_key=%s AND release_version=%s
                                AND savepoint_uri=%s AND status='FINISHED' LIMIT 1""",
                               (key, release, archived_checkpoint))
                if not cursor.fetchone():
                    raise ValueError("Savepoint is not registered for this job and release")
            state_owner = old
            checkpoint_job_id = archived_checkpoint.rpartition("/")[0].rpartition("/")[2] if not prior_savepoint else None
            if reuse_payment_input or (old["status"] == "FAILED" and (prior_savepoint or old["flink_job_id"] != checkpoint_job_id)):
                # A failed restore can have a JobID without having written a checkpoint.
                cursor.execute("""SELECT * FROM job_instance WHERE job_key=%s AND release_version=%s AND id < %s
                                  AND (%s IS NULL OR flink_job_id=%s) AND flink_job_id IS NOT NULL
                                  ORDER BY id DESC LIMIT 1""", (key, release, old["id"], checkpoint_job_id, checkpoint_job_id))
                state_owner = cursor.fetchone()
                if not state_owner:
                    raise RuntimeError("No previous Flink instance owns the archived state")
            savepoint = archived_state_path(flink, state_owner, archived_checkpoint, prior_savepoint)
        elif old:
            old = refresh(cursor, flink, old)
            if old["status"] not in TERMINAL:
                if not restore and old["release_version"] == release and old["flink_job_id"]:
                    return old
                raise RuntimeError("Existing writer or unresolved submission")
            if old["status"] == "FINISHED" and (not restore and old["release_version"] == release
                                               and target in MODELS and not MODELS[target].streaming):
                return old
            if restore:
                savepoint = old["savepoint_uri"]
                if recover_checkpoint:
                    if old["status"] != "FAILED" or not old["flink_job_id"]:
                        raise RuntimeError("Checkpoint recovery requires a failed Flink instance")
                    checkpoint = flink.checkpoints(old["flink_job_id"])["latest"].get("completed") or {}
                    savepoint = checkpoint.get("external_path")
                    root = os.environ["CHECKPOINT_URI"].rstrip("/") + "/"
                    if not savepoint or not savepoint.startswith(root):
                        raise RuntimeError("No completed external checkpoint under the configured storage path")
                if not savepoint or old["release_version"] != release:
                    raise RuntimeError("Restore requires a recorded state path for the same release")
            elif old["flink_job_id"] and (target not in MODELS or MODELS[target].streaming):
                raise RuntimeError("Streaming job restart requires explicit restore")
        elif restore:
            raise RuntimeError("No previous job instance")
        connection.begin()
        try:
            cursor.execute("""INSERT INTO job_instance (job_key,release_version,submission_token,status)
                              VALUES (%s,%s,%s,'SUBMITTING')""", (key, release, token))
            instance_id = cursor.lastrowid
            cursor.execute("""INSERT INTO active_job VALUES (%s,%s)
                              ON DUPLICATE KEY UPDATE instance_id=VALUES(instance_id)""",
                           (key, instance_id))
            action = ("restore-archived" if archived_checkpoint else "restore-checkpoint" if recover_checkpoint
                      else "restore" if restore else "ensure")
            evidence = savepoint
            if verified_offset is not None:
                action, evidence = "cdc-align", json.dumps(verified_offset)
            cursor.execute("INSERT INTO operation_audit (action,job_key,instance_id,evidence) VALUES (%s,%s,%s,%s)",
                           (action, key, instance_id, evidence))
            connection.commit()
        except BaseException:
            connection.rollback()
            raise
        result = flink.run(statements, f"ecommerce:{key}:{token}", savepoint)
        if not result["job_id"]:
            raise RuntimeError("Submission result has no Job ID. Resolve before retrying.")
        cursor.execute("UPDATE job_instance SET flink_job_id=%s,status='SUBMITTED' WHERE id=%s",
                       (result["job_id"], instance_id))
        return refresh(cursor, flink, active(cursor, key))


def status(connection, flink, key):
    with connection.cursor() as cursor, lock(cursor, key):
        record = active(cursor, key)
        if not record:
            return {"job_key": key, "status": "ABSENT"}
        record = refresh(cursor, flink, record)
        if record["status"] == "RUNNING":
            record["last_completed_checkpoint"] = flink.checkpoints(record["flink_job_id"])["latest"].get("completed")
        return record


def stop(connection, flink, key, expected_release):
    with connection.cursor() as cursor, lock(cursor, key):
        record = active(cursor, key)
        if not record:
            raise RuntimeError("No previous job instance")
        if not expected_release or record["release_version"] != expected_release:
            cursor.execute("INSERT INTO operation_audit (action,job_key,instance_id,evidence) VALUES (%s,%s,%s,%s)",
                           ("stop-rejected", key, record["id"], "Requested release differs from the registered instance"))
            raise RuntimeError("Stop requires the currently registered release version")
        record = refresh(cursor, flink, record)
        if record["savepoint_uri"] and record["status"] == "FINISHED":
            return record
        if not record["savepoint_uri"]:
            if record["status"] != "RUNNING":
                raise RuntimeError("Stop requires a running instance")
            cursor.execute("INSERT INTO operation_audit (action,job_key,instance_id) VALUES ('stop',%s,%s)",
                           (key, record["id"]))
            path = flink.stop(record["flink_job_id"], os.environ["SAVEPOINT_URI"])
            cursor.execute("UPDATE job_instance SET savepoint_uri=%s WHERE id=%s", (path, record["id"]))
        flink.wait_finished(record["flink_job_id"], 90)
        return refresh(cursor, flink, active(cursor, key))


def resolve_submission(connection, flink, key, evidence):
    if not evidence.strip() or len(evidence) > 512:
        raise ValueError("Provide definitive failure evidence up to 512 characters")
    with connection.cursor() as cursor, lock(cursor, key):
        old = active(cursor, key)
        if not old or old["flink_job_id"] or old["status"] != "SUBMITTING":
            raise RuntimeError("No unresolved submission for this job")
        found = refresh(cursor, flink, old)
        if found["flink_job_id"]:
            return found
        connection.begin()
        try:
            cursor.execute("UPDATE job_instance SET status='FAILED' WHERE id=%s", (old["id"],))
            cursor.execute("""INSERT INTO operation_audit (action,job_key,instance_id,evidence)
                              VALUES ('resolve-submission',%s,%s,%s)""", (key, old["id"], evidence))
            connection.commit()
        except BaseException:
            connection.rollback()
            raise
        return active(cursor, key)


def reset_failed_bootstrap(connection, flink, key, cancel_uncommitted=False):
    jobs = job_catalog()
    if key not in jobs or jobs[key][0] not in {warehouse.calculate, warehouse.sync}:
        raise ValueError("Only calculated Paimon or serving assets can be reset by this operation")
    renderer, ref = jobs[key]
    layer, name = ref.split(".")

    def check_empty():
        if renderer == warehouse.calculate:
            rows = flink.run(warehouse.catalog() + ["SET 'execution.runtime-mode' = 'batch'",
                             f"SELECT COUNT(*) FROM {layer}.`{name}$snapshots`"])["rows"]
            return bool(rows) and int(rows[0][0]) == 0
        from .semantic import connect as doris

        database = warehouse.identifier(os.environ["DORIS_DATABASE"])
        if not database.endswith("_test"):
            raise ValueError("Serving bootstrap reset requires a _test namespace")
        with doris() as serving, serving.cursor() as query:
            query.execute(f"SELECT COUNT(*) AS records FROM {database}.{name}")
            return query.fetchone()["records"] == 0

    with connection.cursor() as cursor, lock(cursor, key):
        record = active(cursor, key)
        if not record:
            raise RuntimeError("No bootstrap to reset")
        record = refresh(cursor, flink, record)
        if record["status"] not in {"FAILED", "CANCELED"} and not cancel_uncommitted:
            raise RuntimeError("Only a definitively failed bootstrap can be reset")
        if not check_empty():
            raise RuntimeError("Failed bootstrap owns committed data. Restore or reconcile through a backfill.")
        if renderer == warehouse.sync and flink.checkpoints(record["flink_job_id"])["counts"]["completed"]:
            raise RuntimeError("Serving bootstrap already completed a checkpoint")
        if record["status"] not in {"FAILED", "CANCELED"}:
            if not record["flink_job_id"] or flink.checkpoints(record["flink_job_id"])["counts"]["completed"]:
                raise RuntimeError("The active job has checkpoint state or its status cannot be determined")
            flink.cancel(record["flink_job_id"])
            for _ in range(30):
                record = refresh(cursor, flink, record)
                if record["status"] in {"FAILED", "CANCELED"}:
                    break
                time.sleep(1)
            else:
                raise RuntimeError("Flink cancellation is unresolved")
            if not check_empty():
                raise RuntimeError("Target has committed data after cancellation")
        connection.begin()
        try:
            cursor.execute("DELETE FROM active_job WHERE job_key=%s", (key,))
            cursor.execute("""INSERT INTO operation_audit (action,job_key,instance_id,evidence)
               VALUES ('reset-failed-bootstrap',%s,%s,%s)""",
                           (key, record["id"], f"Flink {record['status']}; target is empty"))
            connection.commit()
        except BaseException:
            connection.rollback()
            raise
        return record


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("init", "init-lake", "ensure-running", "status", "stop-savepoint", "restore",
                                           "resolve-submission", "reset-failed-bootstrap"))
    parser.add_argument("job_key", nargs="?")
    parser.add_argument("--release", default="dev")
    parser.add_argument("--request-id", default="initial")
    parser.add_argument("--batch", choices=("A", "B", "C"), default="A")
    parser.add_argument("--evidence", default="")
    parser.add_argument("--cancel-uncommitted", action="store_true")
    args = parser.parse_args()
    if args.action == "init-lake":
        print(Flink().run(warehouse.init(args.batch)))
        return
    with connect() as connection:
        if args.action == "init":
            with connection.cursor() as cursor:
                for statement in DDL:
                    cursor.execute(statement)
                cursor.execute("SHOW COLUMNS FROM operation_audit LIKE 'evidence'")
                if not cursor.fetchone():
                    cursor.execute("ALTER TABLE operation_audit ADD COLUMN evidence VARCHAR(512)")
            return
        if not args.job_key:
            parser.error("job_key required")
        flink = Flink()
        if args.action == "status":
            result = status(connection, flink, args.job_key)
        elif args.action == "stop-savepoint":
            result = stop(connection, flink, args.job_key, args.release)
        elif args.action == "resolve-submission":
            result = resolve_submission(connection, flink, args.job_key, args.evidence)
        elif args.action == "reset-failed-bootstrap":
            result = reset_failed_bootstrap(connection, flink, args.job_key, args.cancel_uncommitted)
        else:
            result = ensure(connection, flink, args.job_key, args.release, args.request_id, args.action == "restore")
        print(json.dumps(result, default=str))


if __name__ == "__main__":
    main()
