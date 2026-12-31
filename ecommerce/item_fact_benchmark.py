"""Compare the item fact plans and RocksDB checkpoints on fixed Paimon inputs."""
import argparse
import json
import re
import time
from pathlib import Path

from . import a_rebuild, warehouse
from .backfill import snapshot_arguments
from .flink import Flink, request
from .model import MODELS
from .quality_reconciliation import pinned


SELLER = "dim.dim_seller"


def run(run_id, prefix, snapshots, output):
    root = a_rebuild.isolated_warehouse()
    model = MODELS[a_rebuild.ITEM_FACT]
    if set(snapshots) != {*model.inputs, SELLER}:
        raise ValueError("Provide snapshots for the three item fact inputs and the baseline seller dimension")

    baseline_sql = model.select.replace("WHERE NOT", f"LEFT JOIN {SELLER} s ON i.seller_id=s.seller_id\n          WHERE NOT", 1)
    flink = Flink()
    report = {"run_id": run_id, "input_prefix": prefix, "input_snapshots": snapshots, "variants": {}}
    input_relations = {ref: a_rebuild.staged_sql(ref, prefix) for ref in snapshots}
    pinned_inputs = {ref: pinned(relation, {relation: snapshots[ref]}) for ref, relation in input_relations.items()}
    with output.open("x", encoding="utf-8") as stream:
        with flink.session() as session:
            for statement in warehouse.catalog() + ["SET 'execution.runtime-mode' = 'batch'",
                                                    "SET 'table.dynamic-table-options.enabled' = 'true'"]:
                flink.sql(session, statement)
            seller_input = pinned_inputs[SELLER]
            count, distinct = flink.sql(session, f"SELECT COUNT(*), COUNT(DISTINCT seller_id) FROM {seller_input}")["rows"][0]
            if int(count) != int(distinct):
                raise RuntimeError("Seller snapshot contains duplicate or null seller keys")
            report["seller_rows"] = int(count)
            expected = None
            for variant, select in (("baseline", baseline_sql), ("optimized", model.select)):
                bounded = a_rebuild.ASSET_REF.sub(lambda match: pinned_inputs[match[0]], select)
                rows = flink.sql(session, bounded, timeout=240)["rows"]
                fingerprint = a_rebuild.fingerprint(rows, model.columns.values())
                if expected is None:
                    expected = fingerprint
                if not fingerprint["rows"] or fingerprint != expected:
                    raise RuntimeError(f"{variant} bounded result differs: {fingerprint}")

                target = f"staging.{run_id}_{variant}"
                ddl = warehouse.paimon(target, model.columns, model.key, "lookup",
                                       {"write-buffer-size": "32 mb", "write-buffer-spillable": "true"})
                flink.sql(session, ddl.replace("CREATE TABLE IF NOT EXISTS", "CREATE TABLE", 1))
                checkpoints = f"hdfs://{root.netloc}/backfill/{run_id}/{variant}/checkpoints"
                statements = a_rebuild.render(model.name, prefix, "unused", checkpoints, 0, snapshots)
                statements[-1] = f"INSERT INTO {target} " + a_rebuild.staged_sql(select, prefix, snapshots)
                with flink.session() as plan_session:
                    for statement in statements[:-1]:
                        flink.sql(plan_session, statement)
                    plan = flink.sql(plan_session, "EXPLAIN PLAN FOR " + statements[-1])["rows"]

                job_id = flink.run(statements, f"ecommerce:benchmark:{run_id}:{variant}")["job_id"]
                start = time.monotonic()
                try:
                    while time.monotonic() - start < 600:
                        detail = flink.status(job_id)
                        if detail["state"] in ("CANCELED", "FAILED", "FINISHED", "SUSPENDED"):
                            raise RuntimeError(f"{variant} job ended in {detail['state']}")
                        checkpoint = flink.checkpoints(job_id)
                        latest = checkpoint["latest"].get("completed")
                        if latest:
                            count = flink.sql(session, f"SELECT COUNT(*) FROM {target}")["rows"][0][0]
                            if int(count) == expected["rows"]:
                                elapsed = round(time.monotonic() - start, 3)
                                columns = ", ".join(model.columns)
                                rows = flink.sql(session, f"SELECT {columns} FROM {target}", timeout=240)["rows"]
                                actual = a_rebuild.fingerprint(rows, model.columns.values())
                                if actual != expected:
                                    raise RuntimeError(f"{variant} streaming result differs: {actual}")
                                config = request(flink.jobs, f"/jobs/{job_id}/checkpoints/config")
                                report["variants"][variant] = {"job_id": job_id, "stream_plan": plan, "result": actual,
                                                               "observed_seconds": elapsed, "checkpoint": latest,
                                                               "checkpoint_counts": checkpoint["counts"],
                                                               "checkpoint_interval_ms": config["interval"],
                                                               "vertices": detail["vertices"]}
                                break
                        time.sleep(4)
                    else:
                        raise TimeoutError(f"{variant} did not reach the fixed input boundary")
                finally:
                    a_rebuild.cancel_candidate(flink, job_id)
            json.dump(report, stream, indent=2)
            stream.write("\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--input-prefix", required=True)
    parser.add_argument("--snapshot", action="append", required=True, metavar="ASSET=ID")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if not all(re.fullmatch(r"[a-z][a-z0-9_]{1,39}", value) for value in (args.run_id, args.input_prefix)):
        parser.error("Use SQL-safe identifiers for the run and input prefix")
    run(args.run_id, args.input_prefix, snapshot_arguments(args.snapshot), args.output)
