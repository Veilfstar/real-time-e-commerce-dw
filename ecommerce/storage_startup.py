"""Guarded recovery of the single-DataNode local test cluster after a cold start."""
import argparse
import hashlib
import json
import os
import re
import subprocess
from datetime import datetime, timezone
from pathlib import Path

from .checkpoint_manifest import hdfs

NODE = "ecommerce-lakehouse-namenode-1"


def startup_gap(message):
    match = re.search(r"^Safe mode is ON\. The reported blocks (\d+) needs additional \d+ blocks "
                      r"to reach the threshold [\d.]+ of total blocks (\d+)\.", message)
    if not match or "will be turned off automatically" not in message:
        raise RuntimeError("Not a recognized automatic startup threshold wait")
    return int(match[2]) - int(match[1])


def audit_quarantine(output, gap, expected):
    def number(label):
        values = re.findall(r"^ *" + re.escape(label) + r":[ \t]*(\d+)", output, re.M)
        if len(values) != 1:
            raise RuntimeError("Incomplete fsck counter: " + label)
        return int(values[0])

    rows = sorted(re.findall(r"^(/[^:\n]+): CORRUPT blockpool \S+ block (blk_\d+)$", output, re.M))
    if (gap <= 0 or "The filesystem under path '/' is CORRUPT" not in output
            or number("Number of data-nodes") != 1 or number("Missing blocks")
            or number("Total block groups (validated)") or number("Corrupt blocks") != gap
            or number("UNDER MIN REPL'D BLOCKS") != gap or len(rows) != gap
            or len({block for _, block in rows}) != gap
            or any(not path.startswith("/quarantine/") for path, _ in rows)):
        raise RuntimeError("Cannot attribute the entire startup gap to quarantine")
    digest = hashlib.sha256("\n".join(path + " " + block for path, block in rows).encode()).hexdigest()
    if digest != expected:
        raise RuntimeError("Quarantine inventory changed")
    return {"quarantined_blocks": gap, "inventory_sha256": digest, "fsck_root": "CORRUPT"}


def safemode():
    raw = subprocess.check_output(["docker", "--context", "default", "exec", NODE, "curl", "-fsS",
                                   "http://localhost:9870/jmx?qry=Hadoop:service=NameNode,name=NameNodeInfo"],
                                  text=True, timeout=15)
    return json.loads(raw)["beans"][0]["Safemode"]


def recover(expected, apply=False):
    if not all(os.getenv(key, "").endswith("_test") for key in ("MYSQL_DATABASE", "DORIS_DATABASE")):
        raise RuntimeError("Only local test databases are supported")
    result = {"utc": datetime.now(timezone.utc).isoformat(), "node": NODE, "action": "NONE"}
    message = safemode()
    if not message and "Safe mode is OFF" in hdfs("dfsadmin", "-safemode", "get"):
        return dict(result, status="ALREADY_WRITABLE")
    gap = startup_gap(message)
    try:
        hdfs("fsck", "/")
    except subprocess.CalledProcessError as error:
        if error.returncode != 1:
            raise
        result.update(audit_quarantine(error.output, gap, expected))
    else:
        raise RuntimeError("No matching quarantine incident")
    for path in ("/warehouse", "/flink/savepoints", "/flink/checkpoints"):
        if "Status: HEALTHY" not in hdfs("fsck", path):
            raise RuntimeError("Unhealthy path: " + path)
    if safemode() != message:
        raise RuntimeError("NameNode state changed during verification")
    if not apply:
        return dict(result, status="ELIGIBLE")
    hdfs("dfsadmin", "-safemode", "leave")
    if "Safe mode is OFF" not in hdfs("dfsadmin", "-safemode", "get"):
        raise RuntimeError("NameNode is still read-only")
    return dict(result, status="WRITABLE", action="LEAVE_STARTUP_SAFEMODE")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--inventory-sha256", required=True, help="Previously verified path and block inventory")
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    with args.output.open("x", encoding="utf-8") as stream:
        try:
            print(json.dumps(recover(args.inventory_sha256, args.apply), indent=2), file=stream)
        except Exception as error:
            print(json.dumps({"status": "FAILED", "error_type": type(error).__name__}), file=stream)
            raise
