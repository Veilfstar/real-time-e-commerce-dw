"""Rebuild the A-batch graph into an isolated Paimon and Doris generation."""
import argparse
import hashlib
import json
import os
import re
import sys
import time
from contextlib import contextmanager, nullcontext
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from urllib.parse import urlsplit

from . import control, deploy, semantic, warehouse
from .audit import EXPECTED
from .compatibility import admin
from .flink import Flink, FlinkError
from .model import MODELS
from .quality_reconciliation import ITEM_FACT, ORDER_FACT, latest_snapshot, pinned
from .replay import connect as replay_connection
from .source import TABLES


ASSET_REF = re.compile(r"\b(?:ods|dim|dwd|dws|quality|audit)\.[a-z][a-z0-9_]*\b")
STATEFUL_REBUILD_MODELS = {ORDER_FACT, ITEM_FACT, "dws.dws_trade_seller_1d"}
ROCKSDB_MEMORY_PER_SLOT_MIB = 128


def staged_sql(statement, prefix, inputs=None):
    def replace(match):
        original = match[0]
        target = "staging." + prefix + original.split(".", 1)[1]
        if inputs and original in inputs:
            snapshot = inputs[original]
            target += f" /*+ OPTIONS('scan.mode' = 'from-snapshot-full', 'scan.snapshot-id' = '{snapshot}') */"
        return target

    return ASSET_REF.sub(replace, statement)


def wait_stage(flink, stage, protected, seconds):
    deadline = time.monotonic() + seconds
    complete = {}
    while time.monotonic() < deadline:
        states = {row["jid"]: row["state"] for row in flink.overview()}
        check_protected(protected, states)
        complete = {}
        for key, job_id in stage.items():
            state = states.get(job_id)
            if state in control.TERMINAL | {"SUSPENDED"}:
                if key in deploy.FINITE_JOBS and state == "FINISHED":
                    complete[key] = {"state": state}
                    continue
                raise RuntimeError(f"Isolated job {key} stopped during startup: {state}")
            if key not in deploy.FINITE_JOBS and state == "RUNNING":
                try:
                    checkpoint = flink.checkpoints(job_id)["latest"].get("completed")
                except FlinkError as error:
                    if error.status == 404:
                        continue
                    raise
                if checkpoint:
                    complete[key] = {"state": state, "checkpoint_id": checkpoint["id"],
                                     "checkpoint_path": checkpoint["external_path"]}
        if len(complete) == len(stage):
            return complete
        time.sleep(3)
    pending = {}
    for key, job_id in stage.items():
        if key in complete:
            continue
        pending[key] = {"job_id": job_id}
        try:
            job = flink.status(job_id)
            checkpoints = flink.checkpoints(job_id)
        except (OSError, FlinkError) as error:
            pending[key]["diagnostics_error"] = type(error).__name__
            continue
        pending[key].update({
            "state": job["state"],
            "checkpoint_counts": checkpoints.get("counts"),
            "in_progress": [{field: item.get(field) for field in
                             ("id", "num_subtasks", "num_acknowledged_subtasks", "trigger_timestamp")}
                            for item in checkpoints.get("history", []) if item.get("status") == "IN_PROGRESS"],
            "vertices": [{"id": vertex["id"], "state": vertex["status"],
                          "records_read": vertex.get("metrics", {}).get("read-records"),
                          "records_written": vertex.get("metrics", {}).get("write-records")}
                         for vertex in job.get("vertices", [])],
        })
    raise TimeoutError("No complete startup evidence: " + json.dumps(pending))


def check_protected(protected, states):
    unhealthy = sorted(job_id for job_id in protected if states.get(job_id) != "RUNNING")
    if unhealthy:
        raise RuntimeError("An existing stream changed state during rehearsal: " + ", ".join(unhealthy))


def cancel_candidate(flink, job_id):
    state = next((row["state"] for row in flink.overview() if row["jid"] == job_id), None)
    if state is None or state in control.TERMINAL:
        return
    try:
        flink.cancel(job_id)
    except FlinkError as error:
        if error.status != 409 or flink.status(job_id)["state"] not in control.TERMINAL:
            raise


def fingerprint(rows, types):
    canonical = []
    for row in rows:
        values = []
        for value, kind in zip(row, types, strict=True):
            if value is not None and kind.startswith(("DECIMAL", "INT", "BIGINT")):
                value = format(Decimal(str(value)), "f")
                if "." in value:
                    value = value.rstrip("0").rstrip(".")
                if value == "-0":
                    value = "0"
            elif value is not None and kind.startswith("TIMESTAMP"):
                value = datetime.fromisoformat(str(value)).isoformat(timespec="milliseconds")
            elif value is not None:
                value = str(value)
            values.append(value)
        canonical.append(json.dumps(values, ensure_ascii=False, separators=(",", ":")))
    digest = hashlib.sha256()
    for value in sorted(canonical):
        digest.update((value + "\n").encode())
    return {"rows": len(canonical), "sha256": digest.hexdigest()}


def provision(flink, session, prefix, database):
    # HMS databases are shared across warehouses. Give every candidate table a distinct name in staging.
    options = {"write-buffer-size": "32 mb", "write-buffer-spillable": "true"}
    for statement in warehouse.init("A", table_options=options):
        if statement.startswith("CREATE DATABASE"):
            continue
        if statement.startswith("CREATE TABLE IF NOT EXISTS "):
            statement = staged_sql(statement, prefix).replace("CREATE TABLE IF NOT EXISTS", "CREATE TABLE", 1)
        flink.sql(session, statement)
    with admin(os.environ["DORIS_HOST"], os.getenv("DORIS_PORT", "9030"), os.environ["DORIS_ADMIN_USER"],
               os.environ["DORIS_ADMIN_PASSWORD"]) as connection, connection.cursor() as cursor:
        cursor.execute(f"CREATE DATABASE {database}")
        cursor.execute(f"USE {database}")
        for statement in warehouse.doris_init("A"):
            if statement.startswith(("CREATE TABLE", "CREATE VIEW")):
                cursor.execute(statement)
        cursor.execute(f"GRANT LOAD_PRIV, SELECT_PRIV ON internal.{database}.* TO %s@'%%'",
                       (os.environ["DORIS_LOAD_USER"],))
        cursor.execute(f"GRANT SELECT_PRIV ON internal.{database}.* TO %s@'%%'", (os.environ["DORIS_QUERY_USER"],))


def render(key, prefix, database, checkpoint_uri, server_id_base, snapshots):
    renderer, target = control.job_catalog("A")[key]
    if renderer is warehouse.cdc:
        statements = renderer(target, server_id_base=server_id_base)
        inputs = {}
    elif renderer is warehouse.sync:
        model = MODELS[target]
        statements = warehouse.sync_target(model, target, database, model.name, label_prefix=database)
        inputs = {target: snapshots[target]}
    else:
        statements = renderer(target)
        inputs = {ref: snapshots[ref] for ref in MODELS[target].inputs} if MODELS[target].streaming else {}
    result = []
    for statement in statements:
        if statement.startswith("SET 'state.checkpoints.dir'"):
            result.extend(["SET 'state.backend.type' = 'rocksdb'",
                           "SET 'state.checkpoints.dir' = " + warehouse.literal(checkpoint_uri)])
        elif (statement.startswith("SET 'parallelism.default'") and renderer is warehouse.calculate
              and target in STATEFUL_REBUILD_MODELS):
            result.append("SET 'parallelism.default' = '2'")
        else:
            result.append(staged_sql(statement, prefix, inputs))
    if renderer is warehouse.calculate and target in STATEFUL_REBUILD_MODELS:
        result.insert(-1, f"SET 'state.backend.rocksdb.memory.fixed-per-slot' = '{ROCKSDB_MEMORY_PER_SLOT_MIB} mb'")
    if inputs:
        result.insert(-1, "SET 'table.dynamic-table-options.enabled' = 'true'")
    return result


def state_goals(baseline, replay_orders):
    counts = baseline["counts"]
    result = {"ods." + spec["asset"]: ("COUNT(*)", counts[name])
              for name, spec in TABLES.items() if spec["batch"] == "A"}
    result.update({ref: ("COUNT(*)", counts[name]) for ref, name in (
        ("dim.dim_customer", "customers"), ("dim.dim_seller", "sellers"), ("dim.dim_product", "products"),
        ("dwd.dwd_trade_order", "orders"), ("dwd.dwd_trade_order_item", "order_items"),
    )})
    result.update({"dim.dim_category": ("COUNT(*)", counts["category_translation"] + 1),
                   "audit.replay_event": ("COUNT(CASE WHEN source_table='orders' AND provenance='olist_source' THEN 1 END)",
                                          replay_orders),
                   "dws.dws_trade_order_1d": ("SUM(order_count)", counts["orders"]),
                   "dws.dws_replay_ingest_1min": ("SUM(replay_ingest_count)", replay_orders)})
    for suffix in ("amount", "product", "category", "seller"):
        result[f"dws.dws_trade_{suffix}_1d"] = ("SUM(item_amount)*100", baseline["item_centavos"])
    return result


def wait_input_boundaries(flink, session, stage, goals, prefix, protected, seconds):
    remaining = {}
    for key in stage:
        renderer, target = control.job_catalog("A")[key]
        if renderer is warehouse.cdc:
            target = "audit.replay_event" if target == "replay_event" else "ods." + TABLES[target]["asset"]
        if renderer is not warehouse.sync and target in goals:
            remaining[target] = goals[target]
    snapshots = {}
    observations = {}
    deadline = time.monotonic() + seconds
    while remaining and time.monotonic() < deadline:
        states = {row["jid"]: row["state"] for row in flink.overview()}
        check_protected(protected, states)
        check_protected({job_id for key, job_id in stage.items() if key not in deploy.FINITE_JOBS}, states)
        for target, (metric, expected) in list(remaining.items()):
            candidate = staged_sql(target, prefix)
            snapshot = latest_snapshot(flink, session, candidate)
            if snapshot is None:
                continue
            relation = pinned(candidate, {candidate: snapshot})
            actual = flink.sql(session, f"SELECT {metric} FROM {relation}", timeout=180)["rows"][0][0]
            observations[target] = actual
            if actual is not None and Decimal(str(actual)) == expected:
                snapshots[target] = snapshot
                del remaining[target]
        if remaining:
            time.sleep(8)
    if remaining:
        raise TimeoutError(f"Candidate input snapshots did not reach the Olist boundary: {observations}")
    return snapshots


def baseline_checks(prefix, database, flink, session, baseline, replay_orders):
    observations = {}
    for name, spec in TABLES.items():
        if spec["batch"] == "A":
            table = staged_sql("ods." + spec["asset"], prefix)
            observations[name] = (flink.sql(session, f"SELECT COUNT(*) FROM {table}")["rows"][0][0],
                                  baseline["counts"][name])
    with semantic.connect() as doris, doris.cursor() as cursor:
        cursor.execute(f"""SELECT SUM(order_count) AS orders, SUM(delivered_order_count) AS delivered,
            SUM(canceled_order_count) AS canceled, SUM(item_amount)*100 AS item_centavos,
            SUM(delivered_item_amount)*100 AS delivered_item_centavos, SUM(freight_amount)*100 AS freight_centavos,
            SUM(item_line_count) AS items FROM {database}.ads_trade_daily_report""")
        totals = cursor.fetchone()
        cursor.execute(f"SELECT SUM(replay_ingest_count) AS replay_orders FROM {database}.ads_replay_overview")
        totals.update(cursor.fetchone())
    expected = {"orders": baseline["counts"]["orders"], "items": baseline["counts"]["order_items"],
                "delivered": baseline["delivered_orders"], "canceled": baseline["canceled_orders"],
                "item_centavos": baseline["item_centavos"], "delivered_item_centavos": baseline["delivered_item_centavos"],
                "freight_centavos": baseline["freight_centavos"], "replay_orders": replay_orders}
    observations.update({f"doris_{key}": (value, expected[key]) for key, value in totals.items()})
    return {name: {"actual": str(actual), "expected": expected, "matched": actual == expected}
            for name, (actual, expected) in observations.items()}


def compare_tables(prefix, database, flink, session):
    result = {}
    with semantic.connect() as doris, doris.cursor() as cursor:
        for ref, model in MODELS.items():
            if model.layer != "dws" or model.batch != "A":
                continue
            fields = ", ".join(model.columns)
            cursor.execute(f"SELECT {fields} FROM {database}.{model.name}")
            serving = fingerprint((tuple(row[field] for field in model.columns) for row in cursor.fetchall()),
                                  model.columns.values())
            rows = flink.sql(session, f"SELECT {fields} FROM {staged_sql(ref, prefix)}", timeout=240)["rows"]
            lake = fingerprint(rows, model.columns.values())
            result[model.name] = {"lake": lake, "doris": serving, "matched": lake == serving}
    return result


@contextmanager
def pause_extensions(run_id):
    keys = set(deploy.jobs("C")) - set(deploy.jobs("A")) - deploy.FINITE_JOBS
    ordered = [key for stage in deploy.topology(deploy.jobs("C")) for key in stage if key in keys]
    flink = Flink()
    with control.connect() as connection:
        original = {key: control.status(connection, flink, key) for key in ordered}
        if not all(row["status"] == "RUNNING" and row.get("last_completed_checkpoint") for row in original.values()):
            raise RuntimeError("A maintenance window requires healthy B/C writers and completed checkpoints")
        attempted = set()
        evidence = {}
        try:
            for key in reversed(ordered):
                attempted.add(key)
                stopped = control.stop(connection, flink, key, original[key]["release_version"])
                evidence[key] = {"before_job_id": original[key]["flink_job_id"], "savepoint": stopped["savepoint_uri"]}
            print(f"Saved and paused {len(evidence)} B/C jobs for the A-batch rebuild", file=sys.stderr, flush=True)
            yield evidence
        finally:
            errors = {}
            restarting = []
            for key in ordered:
                if key not in attempted:
                    continue
                try:
                    state = control.status(connection, flink, key)
                    if state["status"] != "RUNNING":
                        control.ensure(connection, flink, key, original[key]["release_version"],
                                       f"a-rebuild-restore-{run_id}", restore=True)
                    restarting.append(key)
                except (OSError, RuntimeError, ValueError) as error:
                    errors[key] = str(error)
            deadline = time.monotonic() + 360
            for key in restarting:
                try:
                    restored = deploy.ready(connection, flink, key, False, deadline)
                    evidence.setdefault(key, {})["after_job_id"] = restored["flink_job_id"]
                    evidence[key]["completed_checkpoint"] = restored["last_completed_checkpoint"]["id"]
                except (OSError, RuntimeError, ValueError) as error:
                    errors[key] = str(error)
            if errors:
                raise RuntimeError(f"B/C maintenance restore needs attention: {errors}")
            print(f"Verified {len(restarting)} B/C jobs after the maintenance window", file=sys.stderr, flush=True)


def source_boundary():
    baseline = json.loads(EXPECTED.read_text(encoding="utf-8"))
    with replay_connection(read_timeout=180) as source, source.cursor() as cursor:
        cursor.execute("SELECT COUNT(*) FROM replay_event WHERE source_table='orders' AND provenance='olist_source'")
        replay_orders = cursor.fetchone()[0]
    if replay_orders < baseline["counts"]["orders"]:
        raise RuntimeError("The source replay audit has not reached the original Olist order boundary")
    return baseline, replay_orders


def isolated_warehouse():
    root = urlsplit(os.environ["PAIMON_WAREHOUSE"])
    if (not os.environ["MYSQL_DATABASE"].endswith("_test") or not os.environ["DORIS_DATABASE"].endswith("_test")
            or root.scheme != "hdfs" or not root.netloc or not root.path.rstrip("/").endswith("/test")):
        raise ValueError("A-batch rehearsal requires isolated test services")
    return root


def rehearse(run_id, root, baseline, replay_orders, stage_seconds=900, settle_seconds=1800):
    token = hashlib.sha256(run_id.encode()).hexdigest()[:10]
    prefix, database = f"rebuild_{token}_", f"rebuild_{token}_scenario"
    checkpoint_uri = f"hdfs://{root.netloc}/backfill/{database}/checkpoints"
    flink = Flink()
    protected = {row["jid"] for row in flink.overview()
                 if row["state"] == "RUNNING" and row["name"].startswith("ecommerce:")}
    jobs, startup, input_snapshots, timings = {}, {}, {}, []
    goals = state_goals(baseline, replay_orders)

    with control.connect() as locks, locks.cursor() as ledger, control.lock(ledger, "rebuild-a"), flink.session() as session:
        try:
            provision(flink, session, prefix, database)
            flink.sql(session, "SET 'execution.runtime-mode' = 'batch'")
            flink.sql(session, "SET 'table.dynamic-table-options.enabled' = 'true'")
            server_id_base = 1_000_000 + int(token[:5], 16) * 256
            for stage in deploy.topology(deploy.jobs("A")):
                stage_started = time.monotonic()
                upstream = {job_id for key, job_id in jobs.items() if key not in deploy.FINITE_JOBS}
                running = protected | upstream
                check_protected(running, {row["jid"]: row["state"] for row in flink.overview()})
                current = {}
                for key in stage:
                    statements = render(key, prefix, database, checkpoint_uri, server_id_base, input_snapshots)
                    name = f"olist:rebuild:{token}:{key}"
                    current[key] = jobs[key] = flink.run(statements, name)["job_id"]
                    if not current[key]:
                        raise RuntimeError(f"No Flink Job ID for {key}")
                startup.update(wait_stage(flink, current, running, stage_seconds))
                input_snapshots.update(wait_input_boundaries(
                    flink, session, current, goals, prefix, running, settle_seconds))
                timings.append({"jobs": stage, "seconds_to_ready": round(time.monotonic() - stage_started, 2)})
                print(f"Rebuild {run_id}: {len(startup)} jobs are ready; {len(input_snapshots)} input snapshots reconciled",
                      file=sys.stderr, flush=True)
            deadline = time.monotonic() + settle_seconds
            checks = comparisons = {}
            while time.monotonic() < deadline:
                states = {row["jid"]: row["state"] for row in flink.overview()}
                check_protected(protected, states)
                check_protected({job_id for key, job_id in jobs.items() if key not in deploy.FINITE_JOBS}, states)
                checks = baseline_checks(prefix, database, flink, session, baseline, replay_orders)
                if all(row["matched"] for row in checks.values()):
                    comparisons = compare_tables(prefix, database, flink, session)
                    if all(row["matched"] for row in comparisons.values()):
                        running = {key: job_id for key, job_id in jobs.items() if key not in deploy.FINITE_JOBS}
                        startup.update(wait_stage(flink, running, protected, 60))
                        return {"run_id": run_id, "database": database, "staging_table_prefix": prefix,
                                "state_backend": "rocksdb", "paimon_write_buffer": "32 mb",
                                "stateful_models": sorted(STATEFUL_REBUILD_MODELS),
                                "stateful_model_parallelism": 2,
                                "rocksdb_fixed_per_slot_mib": ROCKSDB_MEMORY_PER_SLOT_MIB,
                                "protected_test_streams": len(protected),
                                "jobs": {key: {"job_id": jobs[key], **row} for key, row in startup.items()},
                                "business_checks": checks, "serving_fingerprints": comparisons,
                                "validated_starting_snapshots": input_snapshots,
                                "startup_timings": timings,
                                "reconciliation_seconds": round(settle_seconds - (deadline - time.monotonic()), 2)}
                time.sleep(8)
            differences = [name for name, row in {**checks, **comparisons}.items() if not row["matched"]]
            raise TimeoutError("A-batch isolated rebuild did not reconcile: " + ", ".join(differences))
        finally:
            active = [row["jid"] for row in flink.overview() if row["name"].startswith(f"olist:rebuild:{token}:")
                      and row["state"] not in control.TERMINAL]
            errors = []
            for job_id in reversed(active):
                try:
                    cancel_candidate(flink, job_id)
                except (OSError, RuntimeError) as error:
                    errors.append((job_id, str(error)))
            if errors:
                raise RuntimeError(f"Could not stop isolated Flink jobs: {errors}")
            deadline = time.monotonic() + 60
            while active and time.monotonic() < deadline:
                active = [row["jid"] for row in flink.overview() if row["jid"] in active
                          and row["state"] not in control.TERMINAL]
                if active:
                    time.sleep(2)
            if active:
                raise RuntimeError(f"Isolated Flink jobs are still stopping: {active}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--pause-extensions", action="store_true",
                        help="Save and pause local B/C test jobs, then restore them after rebuilding")
    parser.add_argument("--settle-timeout-seconds", type=int, default=1800,
                        help="Maximum time to reconcile each stage to its source snapshot")
    parser.add_argument("--startup-timeout-seconds", type=int, default=900,
                        help="Maximum time to obtain the first checkpoint or bounded completion at each stage")
    args = parser.parse_args()
    if args.output.exists():
        parser.error("Use a new evidence path")
    if min(args.settle_timeout_seconds, args.startup_timeout_seconds) < 1:
        parser.error("Set positive startup and reconciliation timeouts")
    if not re.fullmatch(r"[a-z][a-z0-9_]{2,23}", args.run_id):
        parser.error("Use a lowercase isolated run ID")
    root = isolated_warehouse()
    baseline, replay_orders = source_boundary()
    print(f"Verified source replay boundary of {replay_orders} orders", file=sys.stderr, flush=True)
    window = pause_extensions(args.run_id) if args.pause_extensions else nullcontext()
    with window as restored:
        evidence = rehearse(args.run_id, root, baseline, replay_orders,
                            args.startup_timeout_seconds, args.settle_timeout_seconds)
    if restored is not None:
        evidence["paused_and_restored"] = restored
    with args.output.open("x", encoding="utf-8", newline="\n") as stream:
        json.dump(evidence, stream, indent=2)
        stream.write("\n")
    print(json.dumps({"jobs": len(evidence["jobs"]), "checks": len(evidence["business_checks"]),
                      "tables": len(evidence["serving_fingerprints"]), "evidence": str(args.output)}))
