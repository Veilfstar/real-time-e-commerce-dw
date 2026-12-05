"""Rebuild aggregate state and rehearse a Doris view switch in an isolated schema."""
import argparse
import hashlib
import json
import os
import time
from datetime import date
from decimal import Decimal

from . import backfill, control, warehouse
from .backfill import LOGISTICS_TARGET, PAYMENT_TARGET, REVIEW_TARGET, SOURCE, TARGET
from .compatibility import admin
from .flink import Flink
from .model import MODELS
from .quality_reconciliation import latest_snapshot


def wait_for(flink, jobs, read, expected):
    deadline = time.monotonic() + 180
    while time.monotonic() < deadline:
        if any(flink.status(job)["state"] in control.TERMINAL for job in jobs):
            raise RuntimeError("A generation job stopped before reconciliation")
        if all(flink.checkpoints(job)["latest"].get("completed") for job in jobs) and read() == expected:
            return
        time.sleep(3)
    raise TimeoutError("Generation data or checkpoint is still pending")


def injector(scenario, target, fields, source_fields, key, token):
    server_id = 10000 + int(token[:4], 16) * 16
    options = warehouse.options({"connector": "mysql-cdc", "hostname": os.environ["CDC_HOST"],
                                 "port": os.getenv("CDC_PORT", "3306"), "username": os.environ["CDC_USER"],
                                 "password": os.environ["CDC_PASSWORD"], "database-name": scenario,
                                 "table-name": "generation_delta", "server-time-zone": "UTC",
                                 "server-id": f"{server_id}-{server_id + 15}", "scan.startup.mode": "initial"})
    columns = ", ".join(f"`{name}`" if name in source_fields else f"CAST(NULL AS {kind})"
                        for name, kind in fields.items())
    return [*warehouse.catalog(), *warehouse.streaming(),
            f"CREATE TEMPORARY TABLE scenario_delta ({warehouse.key_columns(source_fields, key)}) WITH ({options})",
            f"INSERT INTO {target} SELECT {columns} FROM scenario_delta"]


def probe_values(target, day):
    if target == PAYMENT_TARGET:
        return (dict(order_id="cutover-probe", payment_sequential=1, order_date=day, payment_type="credit_card",
                     payment_value="25.30"), {"payment_type": "debit_card", "payment_value": "31.90"},
                [day, "credit_card", "25.30", 1], [day, "debit_card", "31.90", 1])
    if target == REVIEW_TARGET:
        return (dict(review_id="cutover-probe", order_id="cutover-probe-order", review_date=day, review_score=5),
                {"review_score": 1}, [day, 5, 1, 0, 0, 0, 0, 0, 1], [day, 1, 1, 1, 1, 0, 0, 0, 0])
    if target == LOGISTICS_TARGET:
        return (dict(order_id="cutover-probe", biz_date=day, customer_state="SP", delivery_seconds=3600, on_time=1),
                {"customer_state": "RJ", "delivery_seconds": 5400, "on_time": 0},
                [day, "SP", 3600, 1, 1, 1], [day, "RJ", 5400, 1, 0, 1])
    return (dict(order_id="cutover-probe", order_item_id=1, biz_date=day, order_status="delivered", price="25.30",
                 freight_value="2.10"), {"price": "31.90", "order_status": "processing"},
            [day, "25.30", "25.30", "2.10", 1], [day, "31.90", "0.00", "2.10", 1])


def drill_stream(statements):
    intervals = {"SET 'execution.checkpointing.interval'": "15 s",
                 "SET 'execution.checkpointing.min-pause'": "5 s"}
    return [f"{key} = '{intervals[key]}'" if (key := statement.split(" = ", 1)[0]) in intervals else statement
            for statement in statements]


def staged_run(cursor, run_id):
    cursor.execute("SELECT * FROM backfill_run WHERE id=%s AND status='VALIDATED'", (run_id,))
    staged = cursor.fetchone()
    if not staged:
        raise RuntimeError("Cutover requires a validated backfill")
    target = json.loads(staged["evidence"]).get("target_asset", TARGET)
    if target not in backfill.SWITCH_TARGETS:
        raise ValueError("Unknown cutover target")
    return staged, target


def rehearse(run_id, scenario):
    origin = warehouse.identifier(os.environ["DORIS_DATABASE"])
    scenario = warehouse.identifier(scenario)
    if (not origin.endswith("_test") or not os.environ["MYSQL_DATABASE"].endswith("_test")
            or not scenario.endswith("_scenario")):
        raise ValueError("Use the materialized test source and a new isolated scenario database")
    with control.connect() as connection, connection.cursor() as cursor:
        cursor.execute(backfill.DDL)
        staged, target = staged_run(cursor, run_id)
        with control.lock(cursor, "maintenance:" + target):
            if staged_run(cursor, run_id) != (staged, target):
                raise RuntimeError("Cutover staging changed while acquiring the target lock")
            return switch(cursor, run_id, scenario, origin, staged, target)


def switch(ledger, run_id, scenario, origin, staged, target):
    token = hashlib.sha256(f"{run_id}:{scenario}".encode()).hexdigest()[:16]
    source_asset, _ = backfill.EXTENSION_SOURCES.get(target, (SOURCE, "biz_date"))
    source_model = MODELS[source_asset]
    model = MODELS[target]
    prefix = {TARGET: "trade", PAYMENT_TARGET: "payment", REVIEW_TARGET: "review", LOGISTICS_TARGET: "logistics"}[target]
    generation_name = f"{prefix}_generation_{token}"
    generation = "staging." + generation_name
    clone = f"staging.{prefix}_source_{token}"
    view = "trade_amount_active" if target == TARGET else f"{prefix}_active"
    active = f"{scenario}.{view}"
    old = f"{origin}.{model.name}"
    candidate = f"{scenario}.{generation_name}"
    flink = Flink()
    with (flink.session() as session,
          admin(os.environ["DORIS_HOST"], os.getenv("DORIS_PORT", "9030"), os.environ["DORIS_ADMIN_USER"],
                os.environ["DORIS_ADMIN_PASSWORD"]) as doris, doris.cursor() as query,
          admin(os.environ["MYSQL_HOST"], os.getenv("MYSQL_PORT", "3306"), "root", os.environ["MYSQL_ROOT_PASSWORD"])
          as mysql, mysql.cursor() as changes):
        layer, table = map(warehouse.identifier, staged["staging_asset"].split("."))
        for statement in warehouse.catalog() + ["SET 'execution.runtime-mode' = 'batch'",
                                                "SET 'table.dynamic-table-options.enabled' = 'true'"]:
            flink.sql(session, statement)

        snapshot = latest_snapshot(flink, session, source_asset)
        if snapshot is None:
            raise RuntimeError("The source has no committed snapshot")
        source = f"{source_asset} /*+ OPTIONS('scan.snapshot-id' = '{snapshot}') */"
        expected = backfill.calculated_rows(flink, session, model, backfill.aggregate_select(model, source_asset, source))

        def read_lake(asset):
            return backfill.result_rows(flink, session, model, asset)

        start, end = staged["date_start"].isoformat(), staged["date_end"].isoformat()
        interval = [row for row in expected if start <= row[0] < end]
        if not interval or read_lake(f"{layer}.{table}") != interval:
            raise RuntimeError("Current source snapshot and reconciled staging differ in the requested interval")
        flink.sql(session, warehouse.paimon(generation, model.columns, model.key, "lookup"))
        flink.sql(session, warehouse.paimon(clone, source_model.columns, source_model.key, "lookup"))
        copy_job = flink.sql(session, f"INSERT OVERWRITE {clone} SELECT * FROM {source}")["job_id"]
        flink.wait_finished(copy_job, 180)
        clone_snapshot = latest_snapshot(flink, session, clone)
        if clone_snapshot is None:
            raise RuntimeError("The copied source has no committed snapshot")
        probe_date = "2018-12-01"
        if any(row[0] == probe_date for row in expected):
            raise RuntimeError("Scenario date already exists in the source")
        values, patch, inserted, updated = probe_values(target, probe_date)
        probe_fields = {name: source_model.columns[name] for name in values}
        mysql_fields = ", ".join(f"`{name}` {'VARCHAR(64)' if kind == 'STRING' else kind} NOT NULL"
                                 for name, kind in probe_fields.items())
        changes.execute(f"CREATE DATABASE {scenario}")
        delta = f"{scenario}.generation_delta"
        changes.execute(f"CREATE TABLE {delta} ({mysql_fields}, PRIMARY KEY({', '.join(source_model.key)}))")
        changes.execute(f"GRANT SELECT, SHOW VIEW ON {scenario}.* TO %s@'%%'", (os.environ["CDC_USER"],))
        query.execute(f"CREATE DATABASE {scenario}")
        query.execute(f"CREATE TABLE {candidate} LIKE {old}")
        query.execute(f"GRANT LOAD_PRIV, SELECT_PRIV ON internal.{scenario}.{generation_name} TO %s@'%%'",
                      (os.environ["DORIS_LOAD_USER"],))

        def set_view(asset):
            query.execute(f"CREATE OR REPLACE VIEW {active} AS SELECT {', '.join(model.columns)} FROM {asset}")

        def read_doris(asset):
            query.execute(f"SELECT {', '.join(model.columns)} FROM {asset} ORDER BY {', '.join(model.key)}")
            return [[value.isoformat() if isinstance(value, date) else str(value) if isinstance(value, Decimal) else value
                     for value in row] for row in query.fetchall()]

        set_view(old)
        baseline = read_doris(active)
        jobs = []
        events = []
        switched = False
        try:
            streaming_source = (f"{clone} /*+ OPTIONS('scan.mode' = 'from-snapshot-full', "
                                f"'scan.snapshot-id' = '{int(clone_snapshot)}') */")
            streams = [*warehouse.catalog(), *warehouse.streaming(), "SET 'table.dynamic-table-options.enabled' = 'true'"]
            aggregate = backfill.aggregate_select(model, source_asset, streaming_source)
            jobs.append(flink.run(drill_stream([*streams, f"INSERT INTO {generation} {aggregate}"]),
                                  f"olist:cutover:{token}:aggregate")["job_id"])
            wait_for(flink, jobs, lambda: read_lake(generation), expected)
            jobs.append(flink.run(drill_stream(warehouse.sync_target(model, generation, scenario, generation_name)),
                                  f"olist:cutover:{token}:sync")["job_id"])
            wait_for(flink, jobs, lambda: read_doris(candidate), expected)
            if latest_snapshot(flink, session, source_asset) != snapshot or read_doris(active) != baseline:
                raise RuntimeError("Source boundary or old serving data changed before the switch")
            set_view(candidate)
            switched = True
            if read_doris(active) != expected:
                raise RuntimeError("Switched view differs from the rebuilt state")
            jobs.append(flink.run(drill_stream(injector(scenario, clone, source_model.columns, probe_fields,
                                                       source_model.key, token)),
                                  f"olist:cutover:{token}:delta")["job_id"])

            predicate = " AND ".join(f"`{key}`=%s" for key in source_model.key)
            keys = tuple(values[key] for key in source_model.key)
            fields = ", ".join(f"`{name}`" for name in values)
            placeholders = ", ".join(["%s"] * len(values))
            changes.execute(f"INSERT INTO {delta} ({fields}) VALUES ({placeholders})", tuple(values.values()))
            wait_for(flink, jobs, lambda: read_doris(active), sorted([*expected, inserted]))
            events.append({"operation": "insert", "row": inserted})
            updates = ", ".join(f"`{name}`=%s" for name in patch)
            changes.execute(f"UPDATE {delta} SET {updates} WHERE {predicate}", (*patch.values(), *keys))
            wait_for(flink, jobs, lambda: read_doris(active), sorted([*expected, updated]))
            events.append({"operation": "update", "row": updated})
            changes.execute(f"DELETE FROM {delta} WHERE {predicate}", keys)
            wait_for(flink, jobs, lambda: read_doris(active), expected)
            if read_lake(generation) != expected:
                raise RuntimeError("Candidate Paimon aggregate did not return to the frozen baseline")
            events.append({"operation": "delete", "row": None})
        finally:
            if switched:
                set_view(old)
            for job in reversed(jobs):
                if job and flink.status(job)["state"] not in control.TERMINAL:
                    flink.cancel(job)
        if read_doris(active) != baseline:
            raise RuntimeError("Rolled-back view differs from the original result")
        result = {"staged_run": run_id, "source_snapshot": snapshot, "generation": generation,
                  "scenario": scenario, "job_ids": jobs, "validated_days": len({row[0] for row in expected}),
                  "backfill_days": len({row[0] for row in interval}), "serving_view_switched": True,
                  "serving_view_rolled_back": True}
        ledger.execute("INSERT INTO operation_audit (action,job_key,evidence) VALUES (%s,%s,%s)",
                       ("backfill-cutover-drill", model.name, json.dumps(result, separators=(",", ":"))))
        result.update(target_asset=target, source_asset=source_asset, serving_view=active, previous_serving_table=old,
                      validated_groups=len(expected), backfill_groups=len(interval),
                      isolated_source=clone, copy_job_id=copy_job, post_switch_events=events)
        return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--scenario", required=True)
    args = parser.parse_args()
    print(json.dumps(rehearse(args.run_id, args.scenario), indent=2))
