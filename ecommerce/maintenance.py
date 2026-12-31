"""Read Paimon snapshot/file evidence and run native compaction on approved tables."""
import argparse
import json
import re
from contextlib import nullcontext
from datetime import datetime, timedelta, timezone

from .control import TERMINAL, connect, lock
from .flink import Flink
from .model import MODELS
from .warehouse import catalog, literal


def inspect(session, flink, ref):
    layer, table = ref.split(".")
    snapshots = flink.sql(session, f"""SELECT snapshot_id,commit_kind,commit_time
                 FROM {layer}.`{table}$snapshots` ORDER BY snapshot_id DESC LIMIT 10""")["rows"]
    files = flink.sql(session, f"""SELECT COUNT(*),SUM(file_size_in_bytes)
                 FROM {layer}.`{table}$files`""")["rows"]
    return {"asset": ref, "snapshots": snapshots, "file_summary": files}


def review_retention(session, flink, ref, before_snapshot):
    layer, table = ref.split(".")
    def system(suffix):
        return f"{layer}.`{table}${suffix}`"
    consumers = flink.sql(session, f"SELECT consumer_id,next_snapshot_id FROM {system('consumers')}")["rows"]
    tags = flink.sql(session, f"SELECT tag_name,snapshot_id FROM {system('tags')}")["rows"]
    bounds = flink.sql(session, f"SELECT MIN(snapshot_id),MAX(snapshot_id) FROM {system('snapshots')}")["rows"][0]
    return retention_evidence(ref, before_snapshot, bounds, consumers, tags)


def retention_evidence(ref, before_snapshot, bounds, consumers, tags):
    earliest, latest = bounds
    blockers = []
    if latest is None or before_snapshot > int(latest):
        blockers.append("Requested boundary would leave no current snapshot")
    if not consumers:
        blockers.append("No registered Paimon consumer progress")
    blockers.extend(f"Consumer {name} requires snapshot {position}" for name, position in consumers
                    if position is None or int(position) < before_snapshot)
    blockers.extend(f"Tag {name} protects snapshot {position}" for name, position in tags
                    if position is None or int(position) < before_snapshot)
    return {"asset": ref, "before_snapshot_exclusive": before_snapshot, "snapshot_range": [earliest, latest],
            "consumers": consumers, "tags": tags, "blockers": blockers,
            "status": "BLOCKED" if blockers else "REVIEW_REQUIRED"}


def compact_table(session, flink, ref):
    result = flink.sql(session, f"CALL sys.compact({literal(ref)})", timeout=300)
    job_id = result["job_id"]
    if not job_id and result["rows"]:
        job_match = re.fullmatch(r"JobID=([0-9a-f]{32})", str(result["rows"][0][0]))
        if job_match:
            job_id = job_match[1]
    if not job_id:
        raise RuntimeError("Compaction did not yield a verifiable Flink Job ID")
    return job_id, flink.wait_finished(job_id)


def run(ref, compact=False, review_before=None, orphan_before=None):
    if ref not in MODELS:
        raise ValueError("Unknown modeled asset")
    flink = Flink()
    key = MODELS[ref].name
    with connect() as connection, connection.cursor() as cursor:
        writer_guard = lock(cursor, key) if compact else nullcontext()
        with writer_guard, lock(cursor, "maintenance:" + ref), flink.session() as session:
            if compact and any(job["name"].startswith(f"ecommerce:{key}:") and job["state"] not in TERMINAL
                               for job in flink.overview()):
                raise RuntimeError("Compaction requires an inactive writer for this modeled asset")
            for statement in catalog() + ["SET 'execution.runtime-mode' = 'batch'"]:
                flink.sql(session, statement)
            if review_before is not None:
                return review_retention(session, flink, ref, review_before)
            if orphan_before is not None:
                cutoff = literal(orphan_before.strftime("%Y-%m-%d %H:%M:%S"))
                result = flink.sql(session, f"CALL sys.remove_orphan_files({literal(ref)}, {cutoff}, TRUE, 1, 'local')")
                return {"asset": ref, "older_than_utc": orphan_before.isoformat(), "dry_run": True,
                        "columns": result["columns"], "procedure_rows": result["rows"]}
            before = inspect(session, flink, ref)
            if not compact:
                return before
            if not before["snapshots"]:
                raise RuntimeError("Compaction requires a committed snapshot")
            job_id, status = compact_table(session, flink, ref)
            return {"before": before, "compaction_job_id": job_id, "status": status,
                    "after": inspect(session, flink, ref)}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("asset", choices=sorted(MODELS))
    action = parser.add_mutually_exclusive_group()
    action.add_argument("--compact", action="store_true")
    action.add_argument("--review-retention-before", type=int, metavar="SNAPSHOT_ID")
    action.add_argument("--review-orphans-before-utc", type=datetime.fromisoformat, metavar="TIMESTAMP")
    args = parser.parse_args()
    if args.review_retention_before is not None and args.review_retention_before < 1:
        parser.error("Snapshot ID must be positive")
    orphan_before = args.review_orphans_before_utc
    if orphan_before is not None:
        minimum_age = datetime.now(timezone.utc).replace(tzinfo=None) - timedelta(days=1)
        if orphan_before.tzinfo is not None or orphan_before > minimum_age:
            parser.error("Use a UTC cutoff without an offset, at least one day in the past")
    print(json.dumps(run(args.asset, args.compact, args.review_retention_before, orphan_before), indent=2))
