"""Plan bucket-aware compaction only for completed isolated latency runs."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
from types import SimpleNamespace
from urllib.parse import urlsplit

from . import control, maintenance, paimon_backup, replay_latency, warehouse
from .flink import Flink
from .model import MODELS
from .quality_reconciliation import pinned
from .source import TABLES


def targets(report):
    run_id = report["run_id"]
    workload = report["workload"]
    if (not re.fullmatch("[a-z][a-z0-9_]{2,39}", run_id) or workload not in ("orders", "order_items")
            or not report.get("accepted") or replay_latency.acceptance_issues(report)
            or report.get("item_mutations")):
        raise ValueError("Requires an accepted insert-only replay with confirmed cleanup")
    token = hashlib.sha256(run_id.encode()).hexdigest()[:12]
    if report["namespace"] != f"latency_{token}_scenario":
        raise ValueError("Unexpected replay namespace")
    prefix = f"staging.latency_{token}_"
    spec = TABLES[workload]
    refs = ((replay_latency.DWD, replay_latency.DWS) if workload == "orders"
            else (replay_latency.ITEM_DWD, replay_latency.ITEM_DWS))
    return token, {prefix + spec["asset"]: SimpleNamespace(key=spec["key"]),
                   **{prefix + MODELS[ref].name: MODELS[ref] for ref in refs}}


def inventory(session, flink, refs, small_bytes):
    parts = []
    for ref in refs:
        table = ref.split(".")[1]
        parts.append(f"""SELECT '{ref}', `bucket`, COUNT(*), SUM(file_size_in_bytes),
                    SUM(CASE WHEN file_size_in_bytes < {small_bytes} THEN 1 ELSE 0 END)
                    FROM staging.`{table}$files` GROUP BY `bucket`""")
    result = {ref: [] for ref in refs}
    for ref, bucket, files, size, small in flink.sql(session, " UNION ALL ".join(parts), timeout=240)["rows"]:
        result[ref].append(dict(bucket=int(bucket), files=int(files), bytes=int(size), small=int(small)))
    if not all(result.values()):
        raise RuntimeError("Replay data files missing")
    return result


def plan(buckets, minimum):
    if minimum < 2:
        raise ValueError("A bucket needs at least two files to compact")
    return any(row["small"] >= minimum for row in buckets)


def verify_snapshot(session, flink, ref, model):
    table = ref.split(".")[1]
    snapshot = int(flink.sql(session, f"SELECT MAX(snapshot_id) FROM staging.`{table}$snapshots`")["rows"][0][0])
    content = paimon_backup.fingerprint(flink, session, pinned(ref, {ref: snapshot}), model)
    return {"snapshot": snapshot, "content": content}


def run(report, apply=False, minimum=3, small_bytes=1048576):
    root = urlsplit(os.environ["PAIMON_WAREHOUSE"])
    if (root.scheme != "hdfs" or not root.path.rstrip("/").endswith("/test")
            or not os.environ["MYSQL_DATABASE"].endswith("_test") or small_bytes < 1):
        raise ValueError("Requires a test warehouse and positive file size threshold")
    token, tables = targets(report)
    flink = Flink()
    result = {"run_id": report["run_id"], "minimum": minimum, "small_bytes": small_bytes,
              "apply": apply, "tables": {}}
    with (control.connect() as db, db.cursor() as cursor, control.lock(cursor, "compact-replay:" + token),
          flink.session() as session):
        def check_idle():
            if any(job["state"] not in control.TERMINAL and
                   (token in job["name"] or job["jid"] in report["jobs"].values()) for job in flink.overview()):
                raise RuntimeError("Replay writer is still active")

        check_idle()
        for statement in warehouse.catalog() + ["SET 'execution.runtime-mode'='batch'",
                                                "SET 'table.dynamic-table-options.enabled'='true'",
                                                "SET 'table.local-time-zone'='UTC'"]:
            flink.sql(session, statement)
        before = inventory(session, flink, tables, small_bytes)
        for ref, model in tables.items():
            selected = plan(before[ref], minimum)
            entry = result["tables"][ref] = {"before": before[ref], "selected": selected}
            if not (apply and selected):
                continue
            original = entry["original"] = verify_snapshot(session, flink, ref, model)
            if original["content"]["rows"] != report["visible"]:
                raise RuntimeError(f"Unexpected rows in {ref}")
            check_idle()
            entry["job_id"], entry["status"] = maintenance.compact_table(session, flink, ref)
            final = entry["final"] = verify_snapshot(session, flink, ref, model)
            if original["content"] != final["content"]:
                raise RuntimeError(f"Data changed during compaction of {ref}")
            entry["after"] = inventory(session, flink, [ref], small_bytes)[ref]
            entry["files_removed_from_snapshot"] = (sum(b["files"] for b in before[ref])
                                                     - sum(b["files"] for b in entry["after"]))
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--minimum", type=int, default=3)
    parser.add_argument("--small-bytes", type=int, default=1048576)
    args = parser.parse_args()
    if args.output.exists():
        parser.error("Choose a new audit file")
    data = run(json.loads(args.report.read_text(encoding="utf-8")), args.apply, args.minimum, args.small_bytes)
    with args.output.open("x", encoding="utf-8") as stream:
        print(json.dumps(data, indent=2), file=stream)
    print({ref: row["selected"] for ref, row in data["tables"].items()})
