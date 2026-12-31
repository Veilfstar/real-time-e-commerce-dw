"""Reconcile the local B/C extension streams after worker or JobManager failures."""
import argparse
import json
import os
import re
import time
from datetime import datetime, timezone
from pathlib import Path
from urllib.error import URLError
from urllib.parse import urlsplit

from . import acceptance, checkpoint_manifest, control, deploy
from .flink import Flink, request


class RecoveryPending(RuntimeError):
    """The cluster is already recovering this instance."""


def binlog_expired(flink, jid):
    error = request(flink.jobs, f"/jobs/{jid}/exceptions").get("root-exception") or ""
    return "trying to read binlog" in error and "no longer available" in error


def classify(key, record, release, observed):
    if not record or record["release_version"] != release or not record["flink_job_id"]:
        raise RuntimeError(f"{key}: missing registered instance or release mismatch")
    jid = record["flink_job_id"]
    name = f"ecommerce:{key}:{record['submission_token']}"
    if any(row["jid"] != jid and row["name"].startswith(f"ecommerce:{key}:")
           and row["state"] not in control.TERMINAL for row in observed.values()):
        raise RuntimeError(f"{key}: competing writer")
    job = observed.get(jid)
    if record["status"] not in ("RUNNING", "FAILED") and not (
            job and record["status"] in ("CREATED", "INITIALIZING", "SUBMITTED", "RESTARTING")):
        raise RuntimeError(f"{key}: intentional stop or unresolved submission")
    if job is None:
        return "ARCHIVED"
    if job["name"] != name:
        raise RuntimeError(f"{key}: Flink identity mismatch")
    if job["state"] == "FAILED":
        return "FAILED"
    if job["state"] == "RUNNING":
        return "RUNNING"
    if job["state"] in ("RESTARTING", "INITIALIZING", "CREATED", "FAILING"):
        raise RecoveryPending(key)
    # Let Flink finish its own restart. Never undo operator cancellations.
    raise RuntimeError(f"{key}: unsafe recovery state {job['state']}")


def prior_checkpoint(connection, record, latest):
    """Only reuse the restore input if the failed attempt never committed a checkpoint."""
    path = (latest.get("restored") or {}).get("external_path") or ""
    root = os.environ["CHECKPOINT_URI"].rstrip("/")
    if latest.get("completed") or not re.fullmatch(re.escape(root) + r"/[0-9a-f]{32}/chk-\d+", path):
        raise RuntimeError("Missing trusted restore input")
    with connection.cursor() as cursor:
        cursor.execute("""SELECT evidence FROM operation_audit WHERE instance_id=%s
                          AND action IN ('restore-archived','restore-checkpoint') ORDER BY id DESC LIMIT 1""",
                       (record["id"],))
        audit = cursor.fetchone()
    if not audit or audit["evidence"] != path:
        raise RuntimeError("Flink restore input differs from control audit")
    if "Safe mode is OFF" not in checkpoint_manifest.hdfs("dfsadmin", "-safemode", "get"):
        raise RuntimeError("HDFS is read-only")
    if "Status: HEALTHY" not in checkpoint_manifest.hdfs("fsck", urlsplit(path).path):
        raise RuntimeError("Unhealthy restore input")
    checkpoint_manifest.hdfs("dfs", "-test", "-s", path + "/_metadata")
    return path


PAYMENT = "dwd_trade_payment"


def payment_inputs(flink, cutoff_ms):
    from . import warehouse
    sources = ("ods.ods_trade_payment", "dwd.dwd_trade_order")
    query = " UNION ALL ".join(
        f"SELECT '{ref}', MAX(snapshot_id), MAX(commit_time) FROM {ref.split('.')[0]}.`{ref.split('.')[1]}$snapshots`"
        for ref in sources)
    rows = flink.run(warehouse.catalog() + ["SET 'execution.runtime-mode'='batch'",
                                           "SET 'table.local-time-zone'='UTC'", query])["rows"]
    if len(rows) != 2 or {row[0] for row in rows} != set(sources):
        raise RuntimeError("Missing payment input history")
    for ref, snapshot, committed in rows:
        if (not snapshot or not committed or
                datetime.fromisoformat(committed).replace(tzinfo=timezone.utc).timestamp() * 1000 >= cutoff_ms):
            raise RuntimeError(f"{ref}: source changed since payment restore point")
    return sorted(rows)


def payment_fallback(connection, flink, record):
    from .cdc_alignment import verify
    with connection.cursor() as cursor:
        cursor.execute("""SELECT evidence FROM operation_audit WHERE instance_id=%s AND action='restore-archived'
                          ORDER BY id DESC LIMIT 1""", (record["id"],))
        path = (cursor.fetchone() or {}).get("evidence") or ""
    root = os.environ["CHECKPOINT_URI"].rstrip("/")
    match = re.fullmatch(re.escape(root) + r"/([0-9a-f]{32})/chk-\d+", path)
    if not match or match[1] == record["flink_job_id"]:
        raise RuntimeError("No independent payment restore point")
    with connection.cursor() as cursor:
        cursor.execute("""SELECT id FROM job_instance WHERE job_key=%s AND release_version=%s
                          AND flink_job_id=%s AND id < %s""", (PAYMENT, record["release_version"], match[1], record["id"]))
        if not cursor.fetchone():
            raise RuntimeError("Unknown payment state owner")
    if "Status: HEALTHY" not in checkpoint_manifest.hdfs("fsck", urlsplit(path).path.rsplit("/", 1)[0]):
        raise RuntimeError("Damaged payment restore input")
    stat = checkpoint_manifest.hdfs("dfs", "-stat", "%Y %b", path + "/_metadata")
    cutoff, size = map(int, stat.split())
    if size <= 0:
        raise RuntimeError("Empty payment metadata")
    return {"path": path, "metadata_ms": cutoff, "inputs": payment_inputs(flink, cutoff),
            "source": verify({"order_payments"})}


def reconcile(release, apply=False, timeout=300, align_expired=False, recover_payment=False):
    if not os.environ["DORIS_DATABASE"].endswith("_test") or not os.environ["MYSQL_DATABASE"].endswith("_test"):
        raise ValueError("Only local extension test namespaces are supported")
    graph = deploy.extension_graph(deploy.jobs("C"), "A")
    keys = sorted(set(graph) - deploy.FINITE_JOBS)
    flink = Flink()
    with control.connect() as connection:
        with connection.cursor() as cursor:
            records = {k: control.active(cursor, k) for k in keys}
        live = {row["jid"]: row for row in flink.overview()}
        states = {k: classify(k, records[k], release, live) for k in keys}
        pending = {k for k in keys if states[k] != "RUNNING"}
        if len(pending) > request(flink.jobs, "/overview")["slots-available"]:
            raise RuntimeError("Insufficient free slots for recovery")
        missing = {k for k in pending if states[k] == "ARCHIVED"}
        fallback = None
        try:
            paths = checkpoint_manifest.collect("C", "A", release, selected=missing) if missing else {}
        except checkpoint_manifest.DamagedCheckpoint as error:
            if not recover_payment or error.keys != {PAYMENT}:
                raise
            others = missing - {PAYMENT}
            paths = checkpoint_manifest.collect("C", "A", release, selected=others) if others else {}
            fallback = payment_fallback(connection, flink, records[PAYMENT])
            paths[PAYMENT] = fallback["path"]
            states[PAYMENT] = "VERIFIED_PAYMENT_INPUT"
        expired = set()
        for key in pending:
            jid = records[key]["flink_job_id"]
            if states[key] == "FAILED":
                if align_expired and key.startswith("cdc_") and binlog_expired(flink, jid):
                    expired.add(key[4:])
                    states[key] = "ALIGN"
                    continue
                history = flink.checkpoints(jid)["latest"]
                latest = history.get("completed") or {}
                if not latest and history.get("restored"):
                    paths[key] = prior_checkpoint(connection, records[key], history)
                    states[key] = "RETRY_RESTORE"
                    missing.add(key)
                    continue
                prefix = os.environ["CHECKPOINT_URI"].rstrip("/") + "/" + jid + "/chk-"
                if not (latest.get("external_path") or "").startswith(prefix):
                    raise RuntimeError(f"{key}: missing owned external checkpoint")
                paths[key] = latest["external_path"]
        result = {"plan": states, "restored": {}}
        if fallback:
            result["payment_fallback"] = fallback
        if expired:
            from .cdc_alignment import verify
            result["alignment"] = verify(expired)
        if not pending or not apply:
            return result
        if acceptance.validate_doris()["differences"]:
            raise RuntimeError("Materialized A prerequisites differ from baseline")
        for stage in deploy.topology(graph):
            for key in sorted(pending.intersection(stage)):
                old = records[key]
                failed = states[key] == "FAILED"
                reuse = states[key] == "VERIFIED_PAYMENT_INPUT"
                if reuse and payment_inputs(flink, fallback["metadata_ms"]) != fallback["inputs"]:
                    raise RuntimeError("Payment sources changed during recovery")
                control.ensure(connection, flink, key, release, f"auto-{old['id']}", restore=True,
                               reuse_payment_input=reuse,
                               recover_checkpoint=failed, archived_checkpoint=paths[key] if key in missing else None,
                               verified_offset=result["alignment"] if states[key] == "ALIGN" else None,
                               expected_instance=old["id"])
            deadline = time.monotonic() + timeout
            for key in sorted(pending.intersection(stage)):
                try:
                    row = deploy.ready(connection, flink, key, False, deadline)
                except RuntimeError:
                    if align_expired and key.startswith("cdc_") and states[key] != "ALIGN":
                        with connection.cursor() as cursor:
                            failed_job = control.active(cursor, key)
                        if failed_job["status"] == "FAILED" and binlog_expired(flink, failed_job["flink_job_id"]):
                            raise RecoveryPending(f"{key}: expired binlog, recheck alignment next cycle") from None
                    raise
                restored = flink.checkpoints(row["flink_job_id"])["latest"].get("restored")
                aligned = states[key] == "ALIGN"
                if (not row["last_completed_checkpoint"].get("external_path")
                        or (not aligned and (not restored or restored.get("external_path") != paths[key]))):
                    raise RuntimeError(f"{key}: incomplete restore evidence")
                result["restored"][key] = {"job_id": row["flink_job_id"], "source": "alignment" if aligned else paths[key],
                                           "checkpoint": row["last_completed_checkpoint"]["external_path"]}
        return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--release", required=True)
    parser.add_argument("--apply", action="store_true", help="Restore eligible streams, otherwise only inspect")
    parser.add_argument("--recover-payment", action="store_true", help="Allow verified payment fallback on storage damage")
    parser.add_argument("--align-expired", action="store_true", help="Compare all source and ODS rows before CDC realignment")
    parser.add_argument("--output", type=Path, help="Write a new JSON lines audit file")
    parser.add_argument("--watch-seconds", type=int, default=0, help="Repeat inspection every 30s for this period")
    args = parser.parse_args()
    if args.watch_seconds < 0:
        parser.error("Watch duration cannot be negative")
    until = time.monotonic() + args.watch_seconds
    stream = args.output.open("x", encoding="utf-8") if args.output else None
    try:
        while True:
            try:
                report = reconcile(args.release, args.apply, align_expired=args.align_expired,
                                   recover_payment=args.recover_payment)
            except (RecoveryPending, URLError) as error:
                report = {"status": "WAITING", "reason": type(error).__name__}
                if time.monotonic() + 30 > until:
                    print(json.dumps(report), file=stream, flush=True)
                    raise
            except Exception as error:
                print(json.dumps({"checked_at": time.time(), "status": "FAILED",
                                  "error_type": type(error).__name__}), file=stream, flush=True)
                raise
            report["checked_at"] = time.time()
            print(json.dumps(report), file=stream, flush=True)
            if time.monotonic() + 30 > until:
                break
            time.sleep(30)
    finally:
        if stream:
            stream.close()
