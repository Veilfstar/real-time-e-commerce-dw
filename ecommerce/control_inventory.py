"""Reconcile a restored registry against live Flink without rewriting job history."""
import argparse
import json

from . import control, deploy, warehouse
from .flink import Flink, FlinkError


def restored_database(value):
    database = warehouse.identifier(value)
    if not database.endswith("_restore"):
        raise ValueError("Select an isolated restored control database")
    return database


def audit(database, batch, after=None, flink=None):
    database = restored_database(database)
    if after and after >= batch:
        raise ValueError("Select an earlier materialized batch")
    client = flink or Flink()
    graph = deploy.extension_graph(deploy.jobs(batch), after)
    keys = sorted(set(graph) - deploy.FINITE_JOBS)
    with control.connect(database=database) as connection, connection.cursor() as cursor:
        active = {key: control.active(cursor, key) for key in keys}
    observed = {row["jid"]: row for row in client.overview()}
    result = {}
    for key, instance in active.items():
        if instance is None:
            result[key] = {"assessment": "UNREGISTERED"}
            continue
        job_id = instance["flink_job_id"]
        job = observed.get(job_id)
        item = {"instance_id": instance["id"], "job_id": job_id, "release": instance["release_version"],
                "registered_state": instance["status"]}
        if not job:
            item["assessment"] = "STALE" if job_id else "UNRESOLVED_SUBMISSION"
        elif job["name"] != f"ecommerce:{key}:{instance['submission_token']}":
            item["assessment"] = "IDENTITY_MISMATCH"
        elif job["state"] != "RUNNING":
            item.update(assessment="NOT_RUNNING", observed_state=job["state"])
        else:
            try:
                checkpoint = client.checkpoints(job_id)["latest"].get("completed") or {}
            except FlinkError as error:
                if error.status != 404:
                    raise
                item["assessment"] = "STALE"
            else:
                item.update(assessment="HEALTHY" if checkpoint.get("external_path") else "NO_EXTERNAL_CHECKPOINT",
                            observed_state=job["state"], checkpoint_id=checkpoint.get("id"),
                            checkpoint_path=checkpoint.get("external_path"))
        result[key] = item
    return {"database": database, "batch": batch, "after": after, "jobs": result}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("database", type=restored_database)
    parser.add_argument("--batch", choices=("A", "B", "C"), required=True)
    parser.add_argument("--after", choices=("A", "B"))
    parser.add_argument("--expect", choices=("HEALTHY", "STALE"))
    args = parser.parse_args()
    result = audit(args.database, args.batch, args.after)
    matched = args.expect is None or all(job["assessment"] == args.expect for job in result["jobs"].values())
    result.update(status="PASS" if matched else "FAILED", expected=args.expect)
    print(json.dumps(result))
    if not matched:
        raise SystemExit(20)


if __name__ == "__main__":
    main()
