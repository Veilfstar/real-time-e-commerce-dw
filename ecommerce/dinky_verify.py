"""Verify Dinky SQL debugging and export reviewed Flink SQL from a saved task."""
import argparse
import hashlib
import json
import os
from pathlib import Path
from urllib.request import Request, urlopen


def request(path, payload=None, token=None, tenant=None, method=None):
    headers = {"Content-Type": "application/json"}
    if token:
        headers["token"] = token
        headers["Cookie"] = f"tenantId={tenant}"
    endpoint = os.environ.get("DINKY_URL", "http://127.0.0.1:18888").rstrip("/")
    data = json.dumps(payload).encode() if payload is not None else None
    message = Request(endpoint + path, data, headers, method=method)
    with urlopen(message, timeout=90) as response:
        result = json.load(response)
        if result.get("code") != 0 or result.get("success") is not True:
            raise RuntimeError(f"Dinky {path} returned code {result.get('code')}")
        return result["data"], response.headers.get("token")


def login():
    tenant = int(os.environ["DINKY_TENANT_ID"])
    _, token = request("/api/login", {
        "username": os.environ["DINKY_USER"], "password": os.environ["DINKY_PASSWORD"], "tenantId": tenant,
    })
    if not token:
        raise RuntimeError("Dinky did not establish a tenant session")
    return tenant, token


def verify():
    tenant, token = login()
    query = "SHOW CATALOGS"
    result, _ = request("/api/studio/executeDDL", {
        "statement": query, "useRemote": False, "useSession": False, "useResult": True,
        "maxRowNum": 5, "type": "local",
    }, token, tenant)
    if not result["success"] or not result["rowData"] or result.get("jobId"):
        raise RuntimeError("Expected catalogue rows from read-only local debug")
    return {"tenant_id": tenant, "statement": query, "rows": result["rowData"],
            "completed_at": result["endTime"], "job_id": result.get("jobId")}


def sql_text(statement):
    return statement.replace("\r\n", "\n").strip()


def verify_revision(task_id, expected, export=None):
    if task_id < 1 or not expected.strip():
        raise ValueError("A task ID and reviewed SQL are required")
    tenant, token = login()
    task, _ = request(f"/api/task?id={task_id}", token=token, tenant=tenant)
    statement = task.get("statement")
    if task["id"] != task_id or task["dialect"] != "FlinkSql" or not isinstance(statement, str):
        raise ValueError("Dinky did not return the requested Flink SQL task")
    reviewed = sql_text(statement)
    if reviewed != sql_text(expected):
        raise ValueError("Saved Dinky SQL differs from the reviewed SQL")
    evidence = {"tenant_id": tenant, "task_id": task_id, "name": task["name"],
                "updated_at": task["updateTime"], "sql_sha256": hashlib.sha256(reviewed.encode()).hexdigest()}
    if export is not None:
        artifact = (reviewed + "\n").encode("utf-8")
        with export.open("xb") as stream:
            stream.write(artifact)
        evidence["artifact_sha256"] = hashlib.sha256(artifact).hexdigest()
    return evidence


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--task-id", type=int)
    parser.add_argument("--expected-sql", type=Path)
    parser.add_argument("--export-sql", type=Path)
    args = parser.parse_args()
    if (args.task_id is None) != (args.expected_sql is None):
        parser.error("--task-id and --expected-sql must be supplied together")
    if args.export_sql is not None and args.task_id is None:
        parser.error("--export-sql requires a saved task and reviewed SQL")
    evidence = (verify_revision(args.task_id, args.expected_sql.read_text(encoding="utf-8-sig"), args.export_sql)
                if args.task_id is not None else verify())
    print(json.dumps(evidence, indent=2, ensure_ascii=False))
