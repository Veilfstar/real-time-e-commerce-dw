"""Measure original Olist order and item replay through A-batch serving paths."""
import argparse
import hashlib
import json
import math
import os
import re
import time
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import quote, urlsplit

from . import control, replay, warehouse
from .a_rebuild import cancel_candidate, check_protected, wait_stage
from .compatibility import admin
from .flink import Flink, FlinkError, request
from .model import MODELS
from .quality_reconciliation import pinned
from .source import ROOT, TABLES, checksum, columns, mysql_ddl, records


CUSTOMER = "dim.dim_customer"
DWD = "dwd.dwd_trade_order"
DWS = "dws.dws_trade_order_1d"
ITEM_DWD = "dwd.dwd_trade_order_item"
ITEM_DWS = "dws.dws_trade_amount_1d"
PRODUCT = "dim.dim_product"
SELLER = "dim.dim_seller"


def select_sample(size):
    unique_days = {}
    for ordinal, row in records("orders"):
        occurred = row["order_purchase_timestamp"]
        if occurred and row["customer_id"] and row["order_status"] == "delivered":
            unique_days.setdefault(occurred.date(), (ordinal, row))
    days = sorted(unique_days)
    if size > len(days):
        raise ValueError("Sample exceeds the available distinct delivered-order dates")
    return [unique_days[days[index * len(days) // size]] for index in range(size)]


def select_item_sample(size):
    orders = {row["order_id"]: row["order_purchase_timestamp"].date()
              for _, row in records("orders")
              if row["order_purchase_timestamp"] and row["customer_id"] and row["order_status"] == "delivered"}
    unique_days = {}
    for ordinal, row in records("order_items"):
        day = orders.get(row["order_id"])
        if day is not None and all(row[field] is not None and row[field] >= 0 for field in ("price", "freight_value")):
            unique_days.setdefault(day, (ordinal, row, day))
    days = sorted(unique_days)
    if size > len(days):
        raise ValueError("Sample exceeds the distinct delivered-item dates")
    return [unique_days[days[index * len(days) // size]] for index in range(size)]


def percentile(values, fraction):
    return sorted(values)[math.ceil(len(values) * fraction) - 1] if values else None


def emit_events(source, run_id, events, source_table):
    samples = []
    values = []
    for ordinal, row, *item_day in events:
        token = hashlib.sha256(f"{run_id}:{source_table}:{ordinal}".encode()).hexdigest()
        values.append(tuple(row[field] for field in columns(source_table)))
        key = [row[field] for field in TABLES[source_table]["key"]]
        if item_day:
            day = item_day[0]
            expected = [format(row[field], ".2f") for field in ("price", "price", "freight_value")] + [1]
        else:
            day = row["order_purchase_timestamp"].date()
            expected = [1, 1, 0]
        samples.append({"event_id": token, "order_id": row["order_id"], "source_key": key, "source_record": ordinal,
                        "biz_date": day.isoformat(), "expected_counts": expected})
    with source.cursor() as cursor:
        cursor.executemany(replay.upsert_sql(source_table), values)
        cursor.executemany("""INSERT INTO replay_event
            (event_id,run_id,scenario_id,source_table,source_record,source_key,operation,replay_time,provenance)
            VALUES (%s,%s,%s,%s,%s,%s,'INSERT',UTC_TIMESTAMP(6),'olist_source')""",
                           [(row["event_id"], run_id, run_id, source_table, row["source_record"], json.dumps(row["source_key"]))
                            for row in samples])
    source.commit()
    observed = time.monotonic()
    committed_at = datetime.now(timezone.utc).isoformat()
    for row in samples:
        row["commit_ack_utc"] = committed_at
    return observed, samples


def read_serving(cursor, pending, samples, durations, model):
    probe_start = time.monotonic()
    days = [samples[key]["biz_date"] for key in pending]
    params = ",".join(["%s"] * len(days))
    cursor.execute(f"SELECT {', '.join(model.columns)} FROM {model.name} WHERE biz_date IN ({params})", days)
    rows = {day.isoformat(): [format(value, ".2f") if model == MODELS[ITEM_DWS] and index < 3 else int(value)
                            for index, value in enumerate(totals)] for day, *totals in cursor.fetchall()}
    observed = time.monotonic()
    durations.append(observed - probe_start)
    for key in list(pending):
        sample = samples[key]
        if rows.get(sample["biz_date"]) == sample["expected_counts"]:
            sample["doris_visible_utc"] = datetime.now(timezone.utc).isoformat()
            sample["latency_seconds"] = round(observed - pending.pop(key), 3)


def taskmanager_sample(flink):
    metrics = ("Status.JVM.CPU.Load,Status.JVM.Memory.Heap.Used,"
               "Status.JVM.Memory.NonHeap.Used,Status.JVM.Memory.Direct.MemoryUsed")
    try:
        taskmanagers = request(flink.jobs, "/taskmanagers")["taskmanagers"]
        return {task["id"]: {row["id"]: row["value"] for row in
                             request(flink.jobs, f"/taskmanagers/{quote(task['id'], safe='')}/metrics?get={metrics}")}
                for task in taskmanagers}
    except (FlinkError, OSError) as error:
        return {"unavailable": type(error).__name__}


def observe(flink, jobs, source, cursor, events, run_id, interval, batch_size, timeout, report, source_table, model,
            protected):
    samples, pending, queries = {}, {}, []
    batch_started = time.monotonic()
    next_send = next_poll = next_health = batch_started
    event_index = 0
    first_commit = last_commit = None
    while time.monotonic() < batch_started + (len(events) - 1) * interval + timeout:
        now = time.monotonic()
        if event_index < len(events) and now >= next_send:
            sent, emitted = emit_events(source, run_id, events[event_index:event_index + batch_size], source_table)
            for sample in emitted:
                samples[sample["event_id"]] = sample
                pending[sample["event_id"]] = sent
            first_commit = sent if first_commit is None else first_commit
            last_commit = sent
            event_index += len(emitted)
            next_send = batch_started + event_index * interval
        if pending and now >= next_poll:
            read_serving(cursor, pending, samples, queries, model)
            next_poll = time.monotonic() + 2
        if event_index == len(events) and not pending:
            break
        if now >= next_health:
            active = {row["jid"]: row["state"] for row in flink.overview()}
            check_protected(protected, active)
            if any(active.get(job) in control.TERMINAL | {"SUSPENDED"} for job in jobs.values()):
                report["stream_stopped_during_observation"] = True
                break
            report.setdefault("taskmanager_metrics", []).append({
                "elapsed_seconds": round(now - batch_started, 2), "metrics": taskmanager_sample(flink)})
            next_health = now + 10
        wake_at = min(next_poll if pending else math.inf, next_send if event_index < len(events) else math.inf,
                      next_health)
        time.sleep(max(0, min(0.1, wake_at - time.monotonic())))
    latencies = [row["latency_seconds"] for row in samples.values() if "latency_seconds" in row]
    finished = time.monotonic()
    report.update(
        samples=list(samples.values()), requested=len(events), committed=len(samples), visible=len(latencies),
        timeout_seconds_after_last_scheduled_send=timeout, target_p95_seconds=120,
        latency_p50_seconds=percentile(latencies, 0.50), latency_p95_seconds=percentile(latencies, 0.95),
        doris_query_p50_ms=round(1000 * percentile(queries, 0.50), 3) if queries else None,
        doris_query_p95_ms=round(1000 * percentile(queries, 0.95), 3) if queries else None,
        source_commit_rate_per_second=round((len(samples) - batch_size) / (last_commit - first_commit), 3)
        if len(samples) > batch_size else None,
        observed_throughput_per_second=round(len(latencies) / (finished - first_commit), 3)
        if first_commit is not None else None,
    )
    if len(latencies) == len(events):
        report["target_met"] = report["latency_p95_seconds"] <= report["target_p95_seconds"]
    return len(latencies) == len(events)


def verify_replay_audit(source, report):
    with source.cursor() as cursor:
        cursor.execute("SELECT event_id, source_key, replay_time FROM replay_event WHERE run_id=%s",
                       (report["run_id"],))
        audit = {event: (json.loads(key), timestamp) for event, key, timestamp in cursor.fetchall()}
    for sample in report["samples"]:
        key, timestamp = audit.pop(sample["event_id"])
        if key != sample["source_key"]:
            raise RuntimeError("Replay audit business key differs from the observed event")
        sample["mysql_audit_write_utc"] = timestamp.replace(tzinfo=timezone.utc).isoformat()
    if audit:
        raise RuntimeError("Unexpected MySQL replay audit records")


def read_snapshot_commits(flink, session, assets, report, source_table):
    for kind, ref in assets.items():
        layer, table = ref.split(".")
        snapshots = flink.sql(session, f"SELECT snapshot_id, CAST(commit_time AS STRING) "
                                      f"FROM {layer}.`{table}$snapshots` ORDER BY snapshot_id")["rows"]
        fields = ("biz_date",) if kind == "dws" else TABLES[source_table]["key"]
        unobserved = {(row["biz_date"],) if kind == "dws" else tuple(row["source_key"]): row
                      for row in report["samples"]}
        stage = []
        for snapshot, committed in snapshots:
            relation = pinned(ref, {ref: snapshot})
            result = flink.sql(session, f"SELECT {', '.join(fields)} FROM {relation}")["rows"]
            for key in result:
                sample = unobserved.pop(tuple(key), None)
                if sample:
                    sample.setdefault("paimon", {})[kind] = {"first_snapshot": snapshot, "commit_time_utc": committed}
            stage.append({"id": snapshot, "commit_time_utc": committed, "rows": len(result)})
            if not unobserved:
                break
        files = flink.sql(session, f"SELECT COUNT(*) FROM {layer}.`{table}$files`")["rows"][0][0]
        report.setdefault("paimon", {})[kind] = {"snapshots": stage, "latest_data_files": files}

    stage_durations = {"mysql_to_ods": [], "ods_to_dwd": [], "dwd_to_dws": [], "dws_to_doris": []}
    for sample in report["samples"]:
        observed_times = [datetime.fromisoformat(sample["commit_ack_utc"])]
        for layer in assets:
            checkpoint = sample.get("paimon", {}).get(layer)
            observed_times.append(datetime.fromisoformat(checkpoint["commit_time_utc"]).replace(tzinfo=timezone.utc)
                                  if checkpoint else None)
        visible = sample.get("doris_visible_utc")
        observed_times.append(datetime.fromisoformat(visible) if visible else None)
        for durations, earlier, later in zip(stage_durations.values(), observed_times[:-1], observed_times[1:], strict=True):
            if earlier is not None and later is not None:
                durations.append((later - earlier).total_seconds())
    report["stage_durations_seconds"] = {
        key: {"samples": len(values), "p50": percentile(values, 0.50), "p95": percentile(values, 0.95)}
        for key, values in stage_durations.items()
    }


def capture_jobs(flink, jobs, baseline, report):
    for kind, job_id in jobs.items():
        checkpoint = flink.checkpoints(job_id)
        completed = checkpoint["latest"].get("completed") or {}
        last = checkpoint["counts"]
        detail = flink.status(job_id)
        report.setdefault("flink", {})[kind] = {
            "state": detail["state"], "job_id": job_id,
            "completed_during_measurement": last["completed"] - baseline[kind]["completed"],
            "failed_during_measurement": last["failed"] - baseline[kind]["failed"],
            "latest_checkpoint": {key: completed.get(key) for key in
                                  ("id", "end_to_end_duration", "checkpointed_size", "state_size", "external_path")},
            "vertices": [{key: vertex.get(key) for key in ("id", "parallelism", "metrics")}
                         for vertex in detail.get("vertices", [])],
        }


def run(run_id, count, interval, batch_size, timeout, output, checkpoint_interval=30, workload="orders"):
    root = urlsplit(os.environ["PAIMON_WAREHOUSE"])
    if (not os.environ["MYSQL_DATABASE"].endswith("_test") or not os.environ["DORIS_DATABASE"].endswith("_test")
            or root.scheme != "hdfs" or not root.path.rstrip("/").endswith("/test")):
        raise ValueError("Latency replay requires isolated local test services")

    if workload not in ("orders", "order_items"):
        raise ValueError("Unknown replay workload")
    items = workload == "order_items"
    events = select_item_sample(count) if items else select_sample(count)
    ods = "ods." + TABLES[workload]["asset"]
    dwd, dws = (ITEM_DWD, ITEM_DWS) if items else (DWD, DWS)
    model = MODELS[dws]
    dependencies = ((DWD, "order_id"), (PRODUCT, "product_id"), (SELLER, "seller_id")) if items else (
        (CUSTOMER, "customer_id"),)
    token = hashlib.sha256(run_id.encode()).hexdigest()[:12]
    database = f"latency_{token}_scenario"
    lake = {ref: f"staging.latency_{token}_{ref.split('.')[1]}" for ref in (ods, dwd, dws, *(ref for ref, _ in dependencies))}
    report = {
        "run_id": run_id, "namespace": database, "status": "RUNNING", "requested_interval_seconds": interval,
        "source_transaction_rows": batch_size, "workload": workload,
        "scope": f"original Olist {workload}, one record per distinct sale date, MySQL CDC through {model.name}",
        "clock": "host monotonic, MySQL COMMIT response to first matching Doris SELECT; polling every 2 seconds",
        "cdf": "nearest rank", "source_sha256": TABLES[workload]["sha256"], "jobs": {},
        "code_sha256": {name: checksum(ROOT / "ecommerce" / name)
                        for name in ("warehouse.py", "model.py", "replay_latency.py")},
        "checkpoint_interval_seconds": checkpoint_interval,
    }
    if not items:
        report["source_transaction_orders"] = batch_size
    flink = Flink()
    jobs = report["jobs"]
    protected = {row["jid"] for row in flink.overview()
                 if row["name"].startswith("ecommerce:") and row["state"] == "RUNNING"}
    report["other_registered_streams_running_before"] = len(protected)
    report["taskmanagers_before"] = request(flink.jobs, "/taskmanagers")["taskmanagers"]
    output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")

    def staged(statements):
        result = []
        for statement in statements:
            if statement.startswith(("INSERT ", "SELECT ")):
                for ref, target in lake.items():
                    statement = statement.replace(ref, target)
            if statement.startswith("SET 'state.checkpoints.dir'"):
                uri = f"hdfs://{root.netloc}/backfill/{database}/checkpoints"
                statement = "SET 'state.checkpoints.dir' = " + warehouse.literal(uri)
            elif statement.startswith("SET 'execution.checkpointing.interval'"):
                statement = f"SET 'execution.checkpointing.interval' = '{checkpoint_interval} s'"
            result.append(statement)
        return result

    try:
        with (admin(os.environ["MYSQL_HOST"], os.getenv("MYSQL_PORT", "3306"), "root",
                    os.environ["MYSQL_ROOT_PASSWORD"]) as source,
              admin(os.environ["DORIS_HOST"], os.getenv("DORIS_PORT", "9030"), os.environ["DORIS_ADMIN_USER"],
                    os.environ["DORIS_ADMIN_PASSWORD"]) as doris,
              source.cursor() as setup, doris.cursor() as cursor, flink.session() as session):
            setup.execute(f"CREATE DATABASE {database}")
            setup.execute(f"USE {database}")
            setup.execute(mysql_ddl(workload))
            setup.execute(replay.EVENT_DDL)
            setup.execute("SET time_zone = '+00:00'")
            setup.execute(f"GRANT SELECT, SHOW VIEW ON {database}.* TO %s@'%%'", (os.environ["CDC_USER"],))

            cursor.execute(f"CREATE DATABASE {database}")
            cursor.execute(f"USE {database}")
            original = warehouse.identifier(os.environ["DORIS_DATABASE"])
            cursor.execute(f"CREATE TABLE {model.name} LIKE {original}.{model.name}")
            cursor.execute(f"GRANT LOAD_PRIV, SELECT_PRIV ON internal.{database}.{model.name} TO %s@'%%'",
                           (os.environ["DORIS_LOAD_USER"],))

            for statement in warehouse.catalog() + ["SET 'execution.runtime-mode'='batch'",
                                                    "SET 'table.local-time-zone'='UTC'",
                                                    "SET 'table.dynamic-table-options.enabled'='true'"]:
                flink.sql(session, statement)
            for ref, table in lake.items():
                fields, key = (warehouse.flink_fields(workload), TABLES[workload]["key"]) if ref == ods else (
                    MODELS[ref].columns, MODELS[ref].key)
                ddl = warehouse.paimon(table, fields, key, "input" if ref == ods else "lookup")
                flink.sql(session, ddl.replace("CREATE TABLE IF NOT EXISTS", "CREATE TABLE", 1))
            for ref, field in dependencies:
                keys = sorted({event[1][field] for event in events if event[1][field] is not None})
                predicate = f"{field} IN ({', '.join(warehouse.literal(key) for key in keys)})" if keys else "FALSE"
                seed = flink.sql(session, f"INSERT OVERWRITE {lake[ref]} SELECT * FROM {ref} WHERE {predicate}")["job_id"]
                flink.wait_finished(seed, 240)
                rows = int(flink.sql(session, f"SELECT COUNT(*) FROM {lake[ref]}")["rows"][0][0])
                if rows != len(keys):
                    raise RuntimeError(f"Materialized {ref} covered {rows} of {len(keys)} distinct keys")
                report.setdefault("dependency_seeds", {})[ref] = {"job_id": seed, "rows": rows}
                if ref == CUSTOMER:
                    report["seed_job_id"] = seed

            server_id = 300_000_000 + int(token[:6], 16) * 16
            graph = {
                "cdc_" + workload: warehouse.cdc(workload, server_id, database),
                model.name: warehouse.calculate(dws),
                MODELS[dwd].name: warehouse.calculate(dwd),
                "sync_" + model.name: warehouse.sync_target(model, dws, database, model.name, database),
            }
            for key, statements in graph.items():
                job_id = flink.run(staged(statements), f"olist:latency:{token}:{key}")["job_id"]
                if not job_id:
                    raise RuntimeError(f"No Flink job for {key}")
                jobs[key] = job_id
                output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
            wait_stage(flink, jobs, protected, 420)
            cursor.execute(f"SELECT COUNT(*) FROM {model.name}")
            if cursor.fetchone()[0] != 0:
                raise RuntimeError("Serving sample is not empty before replay")
            baseline = {kind: flink.checkpoints(job_id)["counts"] for kind, job_id in jobs.items()}
            source.autocommit(False)
            matched = observe(flink, jobs, source, cursor, events, run_id, interval, batch_size, timeout,
                              report, workload, model, protected)
            output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
            verify_replay_audit(source, report)
            capture_jobs(flink, jobs, baseline, report)
            check_protected(protected, {row["jid"]: row["state"] for row in flink.overview()})
            report["other_registered_streams_protected"] = len(protected)
            report["taskmanagers_after"] = request(flink.jobs, "/taskmanagers")["taskmanagers"]
            read_snapshot_commits(flink, session, {"ods": lake[ods], "dwd": lake[dwd], "dws": lake[dws]}, report, workload)
            report["status"] = "COMPLETE" if matched else "INCOMPLETE"
    except Exception as error:
        report["status"] = "FAILED"
        report["error_type"] = type(error).__name__
        raise
    finally:
        for job_id in reversed(jobs.values()):
            try:
                cancel_candidate(flink, job_id)
            except (FlinkError, OSError) as error:
                report.setdefault("cleanup_errors", {})[job_id] = type(error).__name__
        output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--count", type=int, default=30)
    parser.add_argument("--workload", choices=("orders", "order_items"), default="orders")
    parser.add_argument("--interval", type=float, default=1)
    parser.add_argument("--batch-size", type=int, default=1)
    parser.add_argument("--timeout", type=float, default=360)
    parser.add_argument("--checkpoint-interval", type=int, default=30)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if (not re.fullmatch(r"[a-z][a-z0-9_]{2,39}", args.run_id) or not 1 <= args.batch_size <= args.count
            or not math.isfinite(args.interval) or args.interval <= 0
            or not math.isfinite(args.timeout) or args.timeout < 1 or not 15 <= args.checkpoint_interval <= 120
            or args.output.exists()):
        parser.error("Set an isolated run ID, positive samples, interval and timeout, and a new output")
    result = run(args.run_id, args.count, args.interval, args.batch_size, args.timeout, args.output,
                 args.checkpoint_interval, args.workload)
    print(json.dumps({key: result.get(key) for key in
                      ("status", "committed", "visible", "latency_p50_seconds", "latency_p95_seconds", "target_met")}))
    if result["status"] != "COMPLETE" or result.get("cleanup_errors"):
        raise SystemExit(20)
