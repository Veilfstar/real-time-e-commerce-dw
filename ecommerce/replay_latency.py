"""Measure original Olist order and item replay through A-batch serving paths."""
import argparse
import hashlib
import json
import math
import os
import re
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from threading import Barrier
from urllib.parse import quote, urlsplit

from . import control, replay, warehouse
from .a_rebuild import cancel_candidate, check_protected, wait_stage
from .compatibility import admin, wait_for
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
            protected, metrics_pool=None):
    samples, pending, queries = {}, {}, []
    metric_task = None
    peak_pending = 0
    lags = []
    first_visible = None
    batch_started = time.monotonic()
    next_send = next_poll = next_health = batch_started
    event_index = 0
    first_commit = last_commit = None
    last_batch_index = ((len(events) - 1) // batch_size) * batch_size
    deadline = batch_started + last_batch_index * interval + timeout
    while time.monotonic() < deadline:
        now = time.monotonic()
        if event_index < len(events) and now >= next_send:
            lags.append(now - next_send)
            sent, emitted = emit_events(source, run_id, events[event_index:event_index + batch_size], source_table)
            for sample in emitted:
                samples[sample["event_id"]] = sample
                pending[sample["event_id"]] = sent
            first_commit = sent if first_commit is None else first_commit
            last_commit = sent
            event_index += len(emitted)
            peak_pending = max(peak_pending, len(pending))
            next_send = batch_started + event_index * interval
        if pending and now >= next_poll:
            read_serving(cursor, pending, samples, queries, model)
            if first_visible is None and len(pending) < len(samples):
                first_visible = time.monotonic()
            next_poll = time.monotonic() + 2
        if event_index == len(events) and not pending:
            break
        if now >= next_health:
            active = {row["jid"]: row["state"] for row in flink.overview()}
            check_protected(protected, active)
            if any(active.get(job) in control.TERMINAL | {"SUSPENDED"} for job in jobs.values()):
                report["stream_stopped_during_observation"] = True
                break
            entry = {"elapsed_seconds": round(now - batch_started, 2),
                     "committed": len(samples), "pending": len(pending), "visible": len(samples) - len(pending)}
            report.setdefault("taskmanager_metrics", []).append(entry)
            if metrics_pool is None:
                entry["metrics"] = taskmanager_sample(flink)
            elif metric_task is None or metric_task.done():
                if metric_task:
                    metric_task.result()
                metric_task = metrics_pool.submit(lambda row=entry: row.update(metrics=taskmanager_sample(flink)))
            else:
                entry["metrics"] = {"unavailable": "previous sample still running"}
            next_health = now + 10
        wake_at = min(next_poll if pending else math.inf, next_send if event_index < len(events) else math.inf,
                      next_health, deadline)
        time.sleep(max(0, min(0.1, wake_at - time.monotonic())))
    latencies = [row["latency_seconds"] for row in samples.values() if "latency_seconds" in row]
    finished = time.monotonic()
    if metric_task:
        metric_task.result()
    report.update(
        samples=list(samples.values()), requested=len(events), committed=len(samples), visible=len(latencies),
        send_span_seconds=round(last_commit - first_commit, 3) if first_commit is not None else 0,
        peak_pending=peak_pending, send_lag_p95_seconds=percentile(lags, 0.95),
        first_visible_seconds=round(first_visible - first_commit, 3) if first_visible is not None else None,
        drain_seconds=round(finished - last_commit, 3) if last_commit is not None and not pending else None,
        timeout_seconds_after_last_scheduled_send=timeout, target_p95_seconds=120,
        latency_p50_seconds=percentile(latencies, 0.50), latency_p95_seconds=percentile(latencies, 0.95),
        doris_query_p50_ms=round(1000 * percentile(queries, 0.50), 3) if queries else None,
        doris_query_p95_ms=round(1000 * percentile(queries, 0.95), 3) if queries else None,
        source_commit_rate_per_second=round((len(samples) - batch_size) / (last_commit - first_commit), 3)
        if len(samples) > batch_size and last_commit > first_commit else None,
        observed_throughput_per_second=round(len(latencies) / (finished - first_commit), 3)
        if first_commit is not None and finished > first_commit else None,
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


def commit_item_changes(database, changes, workers):
    ready = Barrier(workers, timeout=45)

    def write(batch):
        with admin(os.environ["MYSQL_HOST"], os.getenv("MYSQL_PORT", "3306"), "root",
                   os.environ["MYSQL_ROOT_PASSWORD"]) as connection, connection.cursor() as cursor:
            connection.select_db(database)
            connection.autocommit(False)
            try:
                for (order_id, item_id), price in batch:
                    if price is None:
                        cursor.execute("DELETE FROM order_items WHERE order_id=%s AND order_item_id=%s", (order_id, item_id))
                    else:
                        cursor.execute("UPDATE order_items SET price=%s WHERE order_id=%s AND order_item_id=%s",
                                       (price, order_id, item_id))
                    if cursor.rowcount != 1:
                        raise RuntimeError("A replay mutation must affect exactly one item")
                # Every worker has applied its disjoint writes before any worker commits.
                ready.wait()
                connection.commit()
                return {"updated": sum(price is not None for _, price in batch),
                        "deleted": sum(price is None for _, price in batch),
                        "commit_ack_utc": datetime.now(timezone.utc).isoformat()}
            except Exception:
                ready.abort()
                raise

    changes = list(changes.items())
    batches = [changes[i * len(changes) // workers:(i + 1) * len(changes) // workers] for i in range(workers)]
    with ThreadPoolExecutor(max_workers=workers) as pool:
        return list(pool.map(write, batches))


def verify_item_mutations(flink, session, serving, lake, jobs, restore_sql, savepoint_dir, report, count, workers):
    """Reconcile each isolated table before and after concurrent CDC mutations and recovery."""
    samples = report["samples"]
    selected = [tuple(sample["source_key"]) for sample in samples[:count]]
    expected = {tuple(sample["source_key"]): (Decimal(sample["expected_counts"][0]),
                                               Decimal(sample["expected_counts"][2])) for sample in samples}
    dates = {tuple(sample["source_key"]): sample["biz_date"] for sample in samples}
    ods = "ods." + TABLES["order_items"]["asset"]
    model = MODELS[ITEM_DWS]
    projection = ", ".join(model.columns)
    checks = report["item_mutations"] = {"mutation_count": count, "workers": workers,
                                         "observations": [], "source_transactions": {}}

    def fact_matches(ref, items):
        rows = flink.sql(session, f"SELECT order_id, order_item_id, price, freight_value FROM {lake[ref]}")["rows"]
        return (len(rows) == len(items)
                and {(order, int(item)): (Decimal(str(price)), Decimal(str(freight)))
                     for order, item, price, freight in rows} == items)

    def verify(step):
        totals = {dates[key]: (price, price, freight, 1) for key, (price, freight) in expected.items()}

        def matching_totals(rows):
            return (len(rows) == len(totals) and
                    {str(day): (Decimal(str(gross)), Decimal(str(delivered)), Decimal(str(freight)), int(line_count))
                     for day, gross, delivered, freight, line_count in rows} == totals)

        def observed():
            serving.execute(f"SELECT {projection} FROM {model.name}")
            if not matching_totals(serving.fetchall()):
                return None
            aggregate = flink.sql(session, f"SELECT {projection} FROM {lake[ITEM_DWS]}")["rows"]
            if matching_totals(aggregate) and all(fact_matches(ref, expected) for ref in (ods, ITEM_DWD)):
                return True
            return None

        wait_for(observed, f"ODS, DWD, DWS and Doris did not agree during {step}")
        checks["observations"].append({"step": step, "expected_line_count": len(expected),
                                       "matched_layers": ["ods", "dwd", "dws", "doris"]})

    def apply(step, changes):
        checks["source_transactions"][step] = commit_item_changes(report["namespace"], changes, workers)
        for key, price in changes.items():
            if price is None:
                del expected[key]
            else:
                expected[key] = (price, expected[key][1])

    verify("insert")
    apply("update", {key: expected[key][0] + Decimal("1.25") for key in selected})
    verify("update")

    key = MODELS[ITEM_DWD].name
    old = jobs[key]
    savepoint = flink.stop(old, savepoint_dir, format_type="CANONICAL")
    checks["savepoint_uri"] = savepoint
    flink.wait_finished(old, 60)
    before_stop_changes = expected.copy()
    apply("while_stopped", {item: None if i % 2 == 0 else expected[item][0] + Decimal("0.75")
                            for i, item in enumerate(selected)})
    wait_for(lambda: True if fact_matches(ods, expected) else None, "Changes during stop did not reach ODS")
    if not fact_matches(ITEM_DWD, before_stop_changes):
        raise RuntimeError("The stopped DWD job did not retain the pre-stop result")
    checks["changes_reached_ods_while_dwd_stopped"] = True

    restored = flink.run(restore_sql, f"olist:latency:restore:{report['namespace']}:{key}", savepoint)["job_id"]
    if not restored:
        raise RuntimeError("No Job ID returned for the restored item fact")
    jobs["restored_" + key] = restored
    verify("after_restore")

    def restore_evidence():
        checkpoint = flink.checkpoints(restored)["latest"]
        return checkpoint if checkpoint.get("completed") and checkpoint.get("restored") else None

    checkpoint = wait_for(restore_evidence, "The restored item fact did not complete a new Checkpoint")
    if checkpoint["restored"]["external_path"] != savepoint:
        raise RuntimeError("Restored item fact reports a different Savepoint path")
    checks["restored_job_id"] = restored
    checks["restored_checkpoint"] = checkpoint["restored"]
    checks["new_checkpoint"] = checkpoint["completed"]


def cleanup_jobs(flink, report, timeout=60):
    """Cancel only this run's jobs, then confirm all terminal states against one shared deadline."""
    states = report["cleanup_states"] = {}
    pending = set(report["jobs"].values())
    for job_id in reversed(report["jobs"].values()):
        try:
            cancel_candidate(flink, job_id)
        except (FlinkError, OSError) as error:
            report.setdefault("cleanup_errors", {})[job_id] = type(error).__name__
    deadline = time.monotonic() + timeout
    while pending:
        try:
            overview = {row["jid"]: row["state"] for row in flink.overview()}
        except (FlinkError, OSError) as error:
            for job_id in pending:
                report.setdefault("cleanup_errors", {}).setdefault(job_id, type(error).__name__)
            return
        for job_id in pending.copy():
            state = states[job_id] = overview.get(job_id, "UNKNOWN")
            if state in control.TERMINAL:
                pending.remove(job_id)
                if state == "FAILED":
                    report.setdefault("cleanup_errors", {})[job_id] = "FAILED"
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            for job_id in pending:
                report.setdefault("cleanup_errors", {}).setdefault(job_id, "TERMINATION_UNCONFIRMED")
            return
        if pending:
            time.sleep(min(1, remaining))


def acceptance_issues(report):
    """Completion describes visibility. Acceptance additionally requires latency and job health."""
    issues = []
    requested = report.get("requested", 0)
    if (report["status"] != "COMPLETE" or requested <= 0
            or not requested == report.get("committed") == report.get("visible")):
        issues.append("INCOMPLETE_REPLAY")
    p95 = report.get("latency_p95_seconds")
    if (report.get("target_met") is not True or p95 is None
            or not 0 <= p95 <= report.get("target_p95_seconds", -1)):
        issues.append("P95_TARGET_NOT_MET")
    # Mutation recovery creates a replacement job after the measurement window.
    measured = {name: jid for name, jid in report["jobs"].items() if not name.startswith("restored_")}
    if not measured or report.get("stream_stopped_during_observation"):
        issues.append("STREAM_UNAVAILABLE")
    for name, jid in measured.items():
        evidence = report.get("flink", {}).get(name, {})
        if evidence.get("job_id") != jid or evidence.get("state") != "RUNNING":
            issues.append(f"STREAM_UNAVAILABLE/{name}")
        elif evidence.get("failed_during_measurement") != 0 or evidence.get("completed_during_measurement", 0) < 1:
            issues.append(f"CHECKPOINT_UNHEALTHY/{name}")
    if report.get("cleanup_errors") or any(
            report.get("cleanup_states", {}).get(jid) not in ("CANCELED", "FINISHED")
            for jid in report["jobs"].values()):
        issues.append("CLEANUP_UNCONFIRMED")
    return issues


def run(run_id, count, interval, batch_size, timeout, output, checkpoint_interval=30, workload="orders", buckets=2,
        verify_mutations=False, mutation_count=1, mutation_workers=1, sustain_seconds=None, fast_visibility=False):
    root = urlsplit(os.environ["PAIMON_WAREHOUSE"])
    if fast_visibility:
        checkpoint_interval = 5
    if (not os.environ["MYSQL_DATABASE"].endswith("_test") or not os.environ["DORIS_DATABASE"].endswith("_test")
            or root.scheme != "hdfs" or not root.path.rstrip("/").endswith("/test")):
        raise ValueError("Latency replay requires isolated local test services")

    if workload not in ("orders", "order_items"):
        raise ValueError("Unknown replay workload")
    items = workload == "order_items"
    if verify_mutations and (not items or not 1 <= mutation_workers <= min(mutation_count, 16) or mutation_count > count):
        raise ValueError("Mutation verification requires item samples and at most one worker per selected item")
    events = select_item_sample(count) if items else select_sample(count)
    if sustain_seconds is not None:
        last_batch = ((count - 1) // batch_size) * batch_size
        if not last_batch or sustain_seconds < 1:
            raise ValueError("Sustained replay requires at least two batches and a positive duration")
        interval = sustain_seconds / last_batch
    ods = "ods." + TABLES[workload]["asset"]
    dwd, dws = (ITEM_DWD, ITEM_DWS) if items else (DWD, DWS)
    model = MODELS[dws]
    dependencies = ((DWD, "order_id"), (PRODUCT, "product_id")) if items else (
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
        "checkpoint_min_pause_seconds": 2 if fast_visibility else 10,
        "discovery_interval_seconds": 1 if fast_visibility else None,
        "paimon_buckets": buckets,
        "sustain_seconds": sustain_seconds,
    }
    if not items:
        report["source_transaction_orders"] = batch_size
    flink = Flink()
    jobs = report["jobs"]
    protected = {row["jid"] for row in flink.overview()
                 if row["name"].startswith("ecommerce:") and row["state"] == "RUNNING"}
    report["other_registered_streams_running_before"] = len(protected)
    report["taskmanagers_before"] = request(flink.jobs, "/taskmanagers")["taskmanagers"]
    with output.open("x", encoding="utf-8") as stream:
        stream.write(json.dumps(report, indent=2) + "\n")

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
            elif statement.startswith("SET 'execution.checkpointing.min-pause'"):
                statement = f"SET 'execution.checkpointing.min-pause' = '{report['checkpoint_min_pause_seconds']} s'"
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
                options = {"bucket": str(buckets)}
                if fast_visibility:
                    options["continuous.discovery-interval"] = "1 s"
                ddl = warehouse.paimon(table, fields, key, "input" if ref == ods else "lookup", options)
                flink.sql(session, ddl.replace("CREATE TABLE IF NOT EXISTS", "CREATE TABLE", 1))
            for ref, field in dependencies:
                keys = sorted({event[1][field] for event in events if event[1][field] is not None})
                selection = f"SELECT * FROM {ref} WHERE FALSE"
                if keys:
                    # A long IN predicate can overflow Flink 1.18 plan serialization.
                    values = ", ".join(f"({warehouse.literal(key)})" for key in keys)
                    selection = (f"SELECT src.* FROM {ref} AS src JOIN (VALUES {values}) AS sample (asset_key) "
                                 f"ON src.{field} = sample.asset_key")
                seed = flink.sql(session, f"INSERT OVERWRITE {lake[ref]} {selection}")["job_id"]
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
            with ThreadPoolExecutor(max_workers=1) as metrics_pool:
                matched = observe(flink, jobs, source, cursor, events, run_id, interval, batch_size, timeout,
                                  report, workload, model, protected, metrics_pool)
            output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
            verify_replay_audit(source, report)
            capture_jobs(flink, jobs, baseline, report)
            check_protected(protected, {row["jid"]: row["state"] for row in flink.overview()})
            report["other_registered_streams_protected"] = len(protected)
            report["taskmanagers_after"] = request(flink.jobs, "/taskmanagers")["taskmanagers"]
            layers = {"ods": lake[ods], "dwd": lake[dwd], "dws": lake[dws]}
            if sustain_seconds is None:
                read_snapshot_commits(flink, session, layers, report, workload)
            elif matched:
                # Avoid a separate batch job for every snapshot of a long-running stream.
                counts = report["final_rows"] = {}
                for layer, table in layers.items():
                    counts[layer] = int(flink.sql(session, f"SELECT COUNT(*) FROM {table}")["rows"][0][0])
                cursor.execute(f"SELECT COUNT(*) FROM {model.name}")
                counts["doris"] = int(cursor.fetchone()[0])
                remaining = {row["event_id"]: time.monotonic() for row in report["samples"]}
                copies = {row["event_id"]: row.copy() for row in report["samples"]}
                read_serving(cursor, remaining, copies, [], model)
                report["final_mismatches"] = len(remaining)
                matched = not remaining and all(n == count for n in counts.values())
            if matched and verify_mutations:
                item_sql = staged(graph[MODELS[ITEM_DWD].name])
                savepoints = f"hdfs://{root.netloc}/backfill/{database}/savepoints"
                verify_item_mutations(flink, session, cursor, lake, jobs, item_sql, savepoints, report,
                                      mutation_count, mutation_workers)
                check_protected(protected, {row["jid"]: row["state"] for row in flink.overview()})
            report["status"] = "COMPLETE" if matched else "INCOMPLETE"
    except Exception as error:
        report["status"] = "FAILED"
        report["error_type"] = type(error).__name__
        raise
    finally:
        cleanup_jobs(flink, report)
        report["acceptance_issues"] = acceptance_issues(report)
        report["accepted"] = not report["acceptance_issues"]
        output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--count", type=int, default=30)
    parser.add_argument("--workload", choices=("orders", "order_items"), default="orders")
    parser.add_argument("--interval", type=float, default=1)
    parser.add_argument("--sustain-seconds", type=int, help="Spread source batches over this duration instead of --interval")
    parser.add_argument("--batch-size", type=int, default=1)
    parser.add_argument("--timeout", type=float, default=360)
    parser.add_argument("--checkpoint-interval", type=int, default=30)
    parser.add_argument("--fast-visibility", action="store_true", help="Use 5s checkpoints, 2s pause, 1s discovery")
    parser.add_argument("--buckets", type=int, choices=(1, 2, 4, 8), default=2)
    parser.add_argument("--verify-item-mutations", action="store_true")
    parser.add_argument("--mutation-count", type=int, default=1)
    parser.add_argument("--mutation-workers", type=int, default=1)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if (not re.fullmatch(r"[a-z][a-z0-9_]{2,39}", args.run_id) or not 1 <= args.batch_size <= args.count
            or not math.isfinite(args.interval) or args.interval <= 0
            or not math.isfinite(args.timeout) or args.timeout < 1 or not 10 <= args.checkpoint_interval <= 120
            or (args.verify_item_mutations and (args.workload != "order_items" or
                not 1 <= args.mutation_workers <= min(args.mutation_count, 16) or args.mutation_count > args.count))
            or (args.sustain_seconds is not None and (args.sustain_seconds < 1 or args.batch_size >= args.count))
            or args.output.exists()):
        parser.error("Set an isolated run ID, positive samples, interval and timeout, and a new output")
    result = run(args.run_id, args.count, args.interval, args.batch_size, args.timeout, args.output,
                 args.checkpoint_interval, args.workload, args.buckets, args.verify_item_mutations,
                 args.mutation_count, args.mutation_workers, args.sustain_seconds, args.fast_visibility)
    print(json.dumps({key: result.get(key) for key in
                      ("status", "committed", "visible", "latency_p50_seconds", "latency_p95_seconds", "target_met",
                       "accepted", "acceptance_issues")}))
    if not result["accepted"]:
        raise SystemExit(20)


if __name__ == "__main__":
    main()
