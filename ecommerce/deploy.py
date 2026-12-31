"""Initialize the warehouse and run its approved job graph from one control entry."""
import argparse
import json
import os
import time
from pathlib import Path

from . import control, semantic, warehouse
from .flink import Flink, request as flink_request
from .model import MODELS
from .source import TABLES


def jobs(batch):
    ods = {"ods." + spec["asset"]: "cdc_" + name for name, spec in TABLES.items() if spec["batch"] <= batch}
    ods["audit.replay_event"] = "cdc_replay_event"
    mapping = {**ods, **{ref: model.name for ref, model in MODELS.items() if model.batch <= batch}}
    graph = {job: () for job in ods.values()}
    graph.update({model.name: tuple(mapping[dep] for dep in model.inputs)
                  for model in MODELS.values() if model.batch <= batch})
    graph.update({"sync_" + model.name: (model.name,)
                  for model in MODELS.values() if model.layer == "dws" and model.batch <= batch})
    return graph


def topology(graph):
    pending = dict(graph)
    while pending:
        ready = [key for key, deps in pending.items() if not (set(deps) & pending.keys())]
        if not ready:
            raise ValueError("Cyclic job dependencies")
        for key in ready:
            unknown = set(graph[key]) - graph.keys()
            if unknown:
                raise ValueError(f"Unknown dependencies for {key}: {sorted(unknown)}")
            del pending[key]
        yield ready


def doris(batch):
    import pymysql

    with pymysql.connect(host=os.environ["DORIS_HOST"], port=int(os.getenv("DORIS_PORT", "9030")),
                         user=os.environ["DORIS_ADMIN_USER"], password=os.environ["DORIS_ADMIN_PASSWORD"],
                         autocommit=True, connect_timeout=5) as conn, conn.cursor() as cursor:
        for statement in warehouse.doris_init(batch):
            cursor.execute(statement)
        database = warehouse.identifier(os.environ["DORIS_DATABASE"])
        external = warehouse.identifier(os.environ["DORIS_EXTERNAL_CATALOG"])
        accounts = {role: (warehouse.identifier(os.environ[f"DORIS_{role}_USER"]),
                           os.environ[f"DORIS_{role}_PASSWORD"]) for role in ("LOAD", "QUERY")}
        if len({accounts["LOAD"][0], accounts["QUERY"][0], os.environ["DORIS_ADMIN_USER"]}) != 3:
            raise ValueError("Doris accounts must have distinct roles")
        for account, password in accounts.values():
            if not password:
                raise ValueError("Doris service password must be set")
            cursor.execute("CREATE USER IF NOT EXISTS %s@'%%' IDENTIFIED BY %s", (account, password))
        cursor.execute(f"GRANT LOAD_PRIV, SELECT_PRIV ON internal.{database}.* TO %s@'%%'", (accounts["LOAD"][0],))
        cursor.execute(f"GRANT SELECT_PRIV ON internal.{database}.* TO %s@'%%'", (accounts["QUERY"][0],))
        cursor.execute(f"GRANT SELECT_PRIV ON {external}.*.* TO %s@'%%'", (accounts["QUERY"][0],))


def ready(connection, flink, key, batch_job, deadline):
    while time.monotonic() < deadline:
        result = control.status(connection, flink, key)
        if batch_job and result["status"] == "FINISHED":
            return result
        if not batch_job and result["status"] == "RUNNING" and result["last_completed_checkpoint"]:
            return result
        if result["status"] in ("FAILED", "CANCELED", "SUSPENDED"):
            raise RuntimeError(f"{key}: {result['status']}")
        time.sleep(3)
    raise TimeoutError(f"{key}: no completed checkpoint or finite result before deadline")


FINITE_JOBS = {"dim_date", "dim_geography"}


def extension_graph(graph, prerequisites):
    if not prerequisites:
        return graph
    prior_jobs = set(jobs(prerequisites))
    return {key: tuple(dep for dep in deps if dep not in prior_jobs)
            for key, deps in graph.items() if key not in prior_jobs}


def capacity(flink, graph):
    streams = peak = 0
    for stage in topology(graph):
        peak = max(peak, streams + len(stage))
        streams += sum(key not in FINITE_JOBS for key in stage)
    overview = flink_request(flink.jobs, "/overview")
    total = overview["slots-total"]
    return {"jobs": len(graph), "streaming_jobs": streams, "minimum_steady_slots": streams,
            "minimum_startup_slots": peak, "registered_slots": total, "available_slots": overview["slots-available"],
            "taskmanagers": overview["taskmanagers"], "registered_slot_shortfall": max(0, peak - total),
            "startup_slot_shortfall": max(0, peak - overview["slots-available"]),
            "basis": "cold start, one slot per job, excluding memory and throughput"}


def failover_capacity(slots, workers):
    """Model the graph alone and the live workload separately, without double counting."""
    sizes = [worker["slotsNumber"] for worker in workers]
    free = [worker["freeSlots"] for worker in workers]
    if (not sizes or len(set(worker["id"] for worker in workers)) != len(workers)
            or len(sizes) != slots["taskmanagers"] or sum(sizes) != slots["registered_slots"]
            or sum(free) != slots["available_slots"]
            or any(size <= 0 or not 0 <= idle <= size for size, idle in zip(sizes, free))):
        raise RuntimeError("Inconsistent worker inventory. Retry after registrations and allocations settle.")
    occupied = sum(sizes) - sum(free)
    remaining = sum(sizes) - max(sizes)
    return {"worker_slots": sorted(sizes, reverse=True), "occupied_slots": occupied,
            "remaining_after_largest_loss": remaining,
            "live_shortfall": max(0, occupied - remaining),
            "graph_shortfall": max(0, slots["minimum_steady_slots"] - remaining)}


def check_available(connection, flink, graph, release, slots):
    """Credit only registered writers of this release that are still running."""
    if not slots["startup_slot_shortfall"]:
        return
    running = {row["jid"]: row["name"] for row in flink.overview() if row["state"] == "RUNNING"}
    reuse = set()
    with connection.cursor() as cursor:
        for key in graph:
            old = control.active(cursor, key)
            if not old or old["release_version"] != release:
                continue
            if key in FINITE_JOBS and old["status"] == "FINISHED":
                reuse.add(key)
            elif running.get(old["flink_job_id"]) == f"ecommerce:{key}:{old['submission_token']}":
                reuse.add(key)
    peak = streams = 0
    for stage in topology(graph):
        new = set(stage) - reuse
        peak = max(peak, streams + len(new))
        streams += len(new - FINITE_JOBS)
    if peak > slots["available_slots"]:
        raise RuntimeError(f"Need {peak} free slots, only {slots['available_slots']} available. No jobs were submitted.")


def start(batch, release, request, timeout, prerequisites=None, restore=False, recover_checkpoints=False,
          archived_checkpoints=None):
    if not os.environ["DORIS_DATABASE"].endswith("_test"):
        from .release import verify

        verify(batch, release)
    flink = Flink()
    graph = jobs(batch)
    if prerequisites:
        from .acceptance import validate_doris, validate_extensions

        if prerequisites >= batch or not os.environ["DORIS_DATABASE"].endswith("_test"):
            raise ValueError("Snapshot-based extension tests require a later batch and a _test namespace")
        baseline = validate_doris()
        if baseline["differences"]:
            raise RuntimeError("A-batch materialized prerequisites differ from source baselines")
        if prerequisites == "B" and validate_extensions("B")["differences"]:
            raise RuntimeError("B-batch materialized prerequisites differ from source baselines")
        graph = extension_graph(graph, prerequisites)
    if (recover_checkpoints or archived_checkpoints is not None) and not prerequisites:
        raise ValueError("This batch checkpoint-recovery entry requires materialized test prerequisites")
    if archived_checkpoints is not None:
        if (not isinstance(archived_checkpoints, dict) or set(archived_checkpoints) != set(graph) - FINITE_JOBS
                or not all(isinstance(path, str) and path for path in archived_checkpoints.values())):
            raise ValueError("An archived checkpoint path is required for each streaming job in the requested graph")
    slots = capacity(flink, graph)
    if slots["minimum_steady_slots"] > slots["registered_slots"]:
        raise RuntimeError(f"Flink graph requires at least {slots['minimum_steady_slots']} stream slots. "
                           f"The cluster has {slots['registered_slots']} registered slots. No jobs were submitted.")
    with control.connect() as connection:
        check_available(connection, flink, graph, release, slots)
        for stage in topology(graph):
            for key in stage:
                streaming = key not in FINITE_JOBS
                result = control.ensure(connection, flink, key, release, request,
                                        restore and streaming, recover_checkpoints and streaming,
                                        (archived_checkpoints or {}).get(key))
                print(json.dumps({"job": key, "id": result["flink_job_id"], "state": result["status"]}),
                      flush=True)
            deadline = time.monotonic() + timeout
            for key in stage:
                ready(connection, flink, key, key in FINITE_JOBS, deadline)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=("doris-init", "start", "graph", "capacity"))
    parser.add_argument("--batch", choices=("A", "B", "C"), default="A")
    parser.add_argument("--release", default="test")
    parser.add_argument("--request", default="bootstrap")
    parser.add_argument("--timeout", type=int, default=900)
    parser.add_argument("--require-n-minus-one", action="store_true",
                        help="Fail capacity check if losing the largest worker breaks live or steady slot demand")
    parser.add_argument("--after", choices=("A", "B"), help="Use previously materialized data in a _test namespace")
    recovery = parser.add_mutually_exclusive_group()
    recovery.add_argument("--restore-existing", action="store_true")
    recovery.add_argument("--recover-failed-checkpoints", action="store_true")
    recovery.add_argument("--recover-archived-checkpoints", type=Path, metavar="MANIFEST")
    args = parser.parse_args()
    if args.require_n_minus_one and args.phase != "capacity":
        parser.error("--require-n-minus-one is only supported by the capacity check")
    if args.phase == "doris-init":
        doris(args.batch)
    elif args.phase == "graph":
        print(json.dumps(jobs(args.batch), indent=2))
    elif args.phase == "capacity":
        if args.after and args.after >= args.batch:
            parser.error("--after must identify an earlier batch")
        client = Flink()
        result = capacity(client, extension_graph(jobs(args.batch), args.after))
        workers = flink_request(client.jobs, "/taskmanagers")["taskmanagers"]
        loss = result["single_worker_loss"] = failover_capacity(result, workers)
        print(json.dumps(result, indent=2))
        if result["startup_slot_shortfall"] or (args.require_n_minus_one and
                                                 (loss["graph_shortfall"] or loss["live_shortfall"])):
            raise SystemExit(20)
    else:
        manifest = args.recover_archived_checkpoints
        archived = json.loads(manifest.read_text(encoding="utf-8-sig")) if manifest else None
        start(args.batch, args.release, args.request, args.timeout, args.after,
              bool(args.restore_existing or args.recover_failed_checkpoints or manifest),
              args.recover_failed_checkpoints, archived)
