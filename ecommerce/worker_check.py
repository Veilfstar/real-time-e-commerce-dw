"""Read-only verification around a local TaskManager replacement."""
import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import time

from . import acceptance, deploy
from .flink import Flink, request


def snapshot(client):
    workers = {}
    for worker in request(client.jobs, "/taskmanagers")["taskmanagers"]:
        memory = worker["memoryConfiguration"]
        workers[worker["id"]] = {
            "slots": worker["slotsNumber"], "free": worker["freeSlots"],
            "process_bytes": memory["totalProcessMemory"],
            "heap_bytes": memory["frameworkHeap"] + memory["taskHeap"],
        }
    streams = {}
    expected = set(deploy.extension_graph(deploy.jobs("C"), "A")) - deploy.FINITE_JOBS
    jobs = [job for job in client.overview() if job["state"] not in {"FINISHED", "FAILED", "CANCELED"}]
    for job in jobs:
        parts = job["name"].split(":")
        if len(parts) != 3 or parts[0] != "ecommerce" or parts[1] not in expected:
            raise RuntimeError("Other workloads present, postpone worker maintenance")
        key = parts[1]
        if key in streams:
            raise RuntimeError("Duplicate active writer for " + key)
        data = client.checkpoints(job["jid"])
        checkpoint = data["latest"].get("completed") or {}
        restore = data["latest"].get("restored") or {}
        streams[key] = {
            "id": job["jid"], "state": job["state"], "checkpoint": checkpoint.get("id"),
            "external": bool(checkpoint.get("external_path")), "restores": data["counts"]["restored"],
            "restored_id": restore.get("id"), "completed": data["counts"]["completed"],
            "failed": data["counts"]["failed"],
        }
    return {"utc": datetime.now(timezone.utc).isoformat(), "workers": workers, "streams": streams,
            "missing": sorted(expected - streams.keys())}


def issues(current, before=None, *, during_loss=False):
    problems = list(current["missing"])
    if during_loss:
        if not before:
            raise ValueError("Worker loss requires a baseline")
        occupied = sum(w["slots"] - w["free"] for w in current["workers"].values())
        if occupied != len(before["streams"]) or set(current["streams"]) != set(before["streams"]):
            problems.append("INCOMPLETE_TAKEOVER")
    elif len(current["workers"]) < 2 or sum(w["slots"] for w in current["workers"].values()) < 45:
        problems.append("INSUFFICIENT_CAPACITY")
    if before:
        removed = before["workers"].keys() - current["workers"].keys()
        added = current["workers"].keys() - before["workers"].keys()
        if during_loss and (len(removed) != 1 or added):
            problems.append("EXPECTED_ONE_WORKER_OFFLINE")
        elif not during_loss and (len(removed) != 1 or len(added) != 1):
            problems.append("EXPECTED_ONE_WORKER_REPLACEMENT")
        # Each local extension stream runs at parallelism one and occupies one slot.
        occupied = sum(before["workers"][k]["slots"] - before["workers"][k]["free"] for k in removed)
        recovered = sum(job["restores"] > before["streams"][key]["restores"]
                        for key, job in current["streams"].items())
        if recovered != occupied:
            problems.append("RESTORE_COUNT_MISMATCH")
    for key, job in current["streams"].items():
        if job["state"] != "RUNNING" or not job["external"] or job["checkpoint"] is None:
            problems.append(key)
        elif before:
            old = before["streams"][key]
            if (old["id"] != job["id"] or job["completed"] <= old["completed"]
                    or job["checkpoint"] <= old["checkpoint"]):
                problems.append(key)
            elif job["restores"] > old["restores"] and (
                    job["restored_id"] is None or job["restored_id"] < old["checkpoint"]
                    or job["checkpoint"] <= job["restored_id"]):
                problems.append(key)
    return problems


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--before", type=Path)
    parser.add_argument("--during-loss", action="store_true", help="Verify takeover before the failed worker returns")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--timeout", type=int, default=240)
    args = parser.parse_args()
    before = json.loads(args.before.read_text(encoding="utf-8")) if args.before else None
    if args.during_loss and not before:
        parser.error("--during-loss requires --before")
    if args.output.exists() or (before and not before.get("passed")):
        parser.error("A new output and valid baseline are required")
    client = Flink()
    deadline = time.monotonic() + args.timeout
    while True:
        result = snapshot(client)
        result["issues"] = issues(result, before, during_loss=args.during_loss)
        if not before or not result["issues"] or time.monotonic() >= deadline:
            break
        time.sleep(5)
    if before:
        result["new_failed_checkpoints"] = sum(row["failed"] - before["streams"][k]["failed"]
                                               for k, row in result["streams"].items())
    if before and not args.during_loss and not result["issues"]:
        result["restored"] = [k for k, row in result["streams"].items()
                              if row["restores"] > before["streams"][k]["restores"]]
        result["extensions"] = acceptance.validate_extensions("C")
        result["doris"] = acceptance.validate_doris()
        if result["extensions"]["differences"] or result["doris"]["differences"]:
            result["issues"].append("DATA_MISMATCH")
    result["passed"] = not result["issues"]
    with args.output.open("x", encoding="utf-8") as stream:
        print(json.dumps(result, indent=2), file=stream)
    print(result["passed"], result["issues"], result.get("restored"))
    if not result["passed"]:
        raise SystemExit(20)


if __name__ == "__main__":
    main()
