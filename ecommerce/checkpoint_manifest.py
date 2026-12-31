"""Collect completed checkpoint metadata for the local archived-extension recovery."""
import argparse
import json
import os
import re
import subprocess
from pathlib import Path
from urllib.parse import urlsplit

from . import control, deploy


class DamagedCheckpoint(RuntimeError):
    def __init__(self, keys):
        self.keys = keys
        super().__init__("Damaged checkpoint storage for " + ", ".join(sorted(keys)))


def damaged_owners(root):
    """Allow unrelated jobs only when every corrupt block has an identified owner."""
    path = urlsplit(root).path
    try:
        output = hdfs("fsck", path)
    except subprocess.CalledProcessError as error:
        if error.returncode != 1 or not error.output:
            raise
        output = error.output
        if "Status: CORRUPT" not in output:
            raise
    if "Status: HEALTHY" in output:
        return set()
    total = re.search(r"(?im)^\s*Corrupt blocks:\s*(\d+)", output)
    missing = re.search(r"(?im)^\s*Missing blocks:\s*(\d+)", output)
    hits = re.findall("^" + re.escape(path) + r"/([a-f0-9]{32})/[^:\n]+: CORRUPT blockpool \S+ block (blk_\d+)",
                      output, re.M)
    if ("Status: CORRUPT" not in output or not missing or int(missing[1]) or not hits or not total
            or len({block for _, block in hits}) != int(total[1])):
        raise RuntimeError("Cannot isolate all unhealthy checkpoint files")
    return {owner for owner, _ in hits}


def hdfs(*args):
    return subprocess.check_output(["docker", "--context", "default", "exec", "ecommerce-lakehouse-namenode-1",
                                    "hdfs", *args], text=True, stderr=subprocess.PIPE)


def collect(batch, after, release, use_savepoints=False, *, selected=None):
    if batch <= after or not os.environ["DORIS_DATABASE"].endswith("_test"):
        raise ValueError("Checkpoint discovery requires the local test extension graph")
    keys = sorted(set(deploy.jobs(batch)) - set(deploy.jobs(after)) - deploy.FINITE_JOBS)
    if selected is not None:
        if not selected or not set(selected).issubset(keys):
            raise ValueError("Select registered extension streams")
        keys = sorted(selected)
    root = os.environ["CHECKPOINT_URI"].rstrip("/")
    with control.connect() as connection, connection.cursor() as cursor:
        records = {key: control.active(cursor, key) for key in keys}
        if any(not row or row["release_version"] != release or not row["flink_job_id"] for row in records.values()):
            raise RuntimeError("Control records are missing or the registered releases differ")
        if "Safe mode is OFF" not in hdfs("dfsadmin", "-safemode", "get"):
            raise RuntimeError("Wait for HDFS to leave safe mode before collecting state for recovery")
        if use_savepoints:
            roots = os.environ["SAVEPOINT_URI"].rstrip("/")
            if "Status: HEALTHY" not in hdfs("fsck", urlsplit(roots).path):
                raise RuntimeError("Savepoint storage is unhealthy")
            listing = hdfs("dfs", "-ls", roots + "/*/_metadata")
            files = {line.split()[-1].removesuffix("/_metadata") for line in listing.splitlines()
                     if line.endswith("/_metadata")}
            result = {}
            for key in keys:
                cursor.execute("""SELECT savepoint_uri FROM job_instance WHERE job_key=%s AND release_version=%s
                                  AND status='FINISHED' AND savepoint_uri IS NOT NULL ORDER BY id DESC""", (key, release))
                value = next((row["savepoint_uri"] for row in cursor.fetchall() if row["savepoint_uri"] in files), None)
                if not value:
                    raise RuntimeError("No healthy registered Savepoint for " + key)
                result[key] = value
            return result
    damaged = damaged_owners(root)
    affected = {key for key in keys if records[key]["flink_job_id"] in damaged}
    if affected:
        raise DamagedCheckpoint(affected)
    listing = hdfs("dfs", "-ls", root + "/*/chk-*/_metadata")
    pattern = re.compile(re.escape(root) + r"/([a-f0-9]{32})/chk-([0-9]+)/_metadata$")
    candidates = {}
    for line in listing.splitlines():
        match = pattern.search(line)
        if match:
            candidates.setdefault(match[1], []).append((int(match[2]), match.group(0).rsplit("/", 1)[0]))
    missing = [key for key, row in records.items() if row["flink_job_id"] not in candidates]
    if missing:
        raise RuntimeError("Missing completed HDFS checkpoints for " + ", ".join(missing))
    return {key: max(candidates[row["flink_job_id"]])[1] for key, row in records.items()}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--batch", choices=("B", "C"), required=True)
    parser.add_argument("--after", choices=("A", "B"), required=True)
    parser.add_argument("--release", required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--use-savepoints", action="store_true")
    args = parser.parse_args()
    mapping = collect(args.batch, args.after, args.release, args.use_savepoints)
    with args.output.open("x", encoding="utf-8") as stream:
        json.dump(mapping, stream, indent=2)
        stream.write("\n")
    print(json.dumps({"stream_jobs": len(mapping), "manifest": str(args.output)}))
