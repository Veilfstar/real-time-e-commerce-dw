"""Flink 1.18 SQL Gateway and JobManager client."""
import contextlib
import json
import os
import re
import time
from urllib.error import HTTPError
from urllib.request import Request, urlopen


class FlinkError(RuntimeError):
    def __init__(self, operation, status):
        super().__init__(f"Flink {operation}: {status}")
        self.status = status


def request(base, path, method="GET", payload=None):
    data = json.dumps(payload).encode() if payload is not None else None
    req = Request(base.rstrip("/") + path, data=data, method=method,
                  headers={"Content-Type": "application/json"})
    try:
        with urlopen(req, timeout=20) as response:
            body = response.read()
            return json.loads(body) if body else {}
    except HTTPError as error:
        # Statement diagnostics can embed connector credentials.
        raise FlinkError(path.split("?")[0], error.code) from None


class Flink:
    def __init__(self, *, gateway=None, jobs=None):
        self.gateway = gateway or os.environ["FLINK_GATEWAY_URL"]
        self.jobs = jobs or os.environ["FLINK_REST_URL"]

    @contextlib.contextmanager
    def session(self):
        session = request(self.gateway, "/v2/sessions", "POST", {})["sessionHandle"]
        path = f"/v2/sessions/{session}"
        try:
            yield path
        finally:
            with contextlib.suppress(OSError, FlinkError, ValueError):
                request(self.gateway, path, "DELETE")

    def sql(self, session, statement, timeout=120):
        operation = request(self.gateway, session + "/statements", "POST",
                            {"statement": statement})["operationHandle"]
        path = f"{session}/operations/{operation}"
        next_path = path + "/result/0?rowFormat=JSON"
        deadline = time.monotonic() + timeout
        rows, job_id, columns = [], None, []
        while next_path:
            if time.monotonic() >= deadline:
                raise TimeoutError(f"Flink SQL operation {operation} exceeded deadline")
            page = request(self.gateway, next_path)
            result_type = page["resultType"]
            if result_type == "NOT_READY":
                time.sleep(0.5)
                continue
            results = page.get("results") or {}
            columns = [col["name"] for col in results.get("columns", [])] or columns
            rows.extend(row["fields"] for row in results.get("data", []))
            job_id = page.get("jobID") or page.get("jobId") or job_id
            if job_id and not page.get("isQueryResult"):
                break
            next_path = page.get("nextResultUri")
            if next_path and "rowFormat" not in next_path:
                next_path += ("&" if "?" in next_path else "?") + "rowFormat=JSON"
        if job_id is None and columns == ["job id"] and rows and re.fullmatch("[a-f0-9]{32}", str(rows[0][0])):
            job_id = rows[0][0]
        return {"rows": rows, "columns": columns, "job_id": job_id}

    def run(self, statements, job_name=None, savepoint=None):
        with self.session() as session:
            if job_name:
                self.sql(session, f"SET 'pipeline.name' = '{job_name}'")
            if savepoint:
                from .warehouse import literal
                self.sql(session, "SET 'execution.savepoint.path' = " + literal(savepoint))
            result = None
            for statement in statements:
                result = self.sql(session, statement)
            return result

    def overview(self):
        return request(self.jobs, "/jobs/overview")["jobs"]

    def status(self, job_id):
        return request(self.jobs, f"/jobs/{job_id}")

    def checkpoints(self, job_id):
        return request(self.jobs, f"/jobs/{job_id}/checkpoints")

    def wait_finished(self, job_id, timeout=300):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            state = self.status(job_id)["state"]
            if state == "FINISHED":
                return state
            if state in ("FAILED", "CANCELED", "SUSPENDED"):
                raise FlinkError(f"bounded job {job_id}", state)
            time.sleep(2)
        raise TimeoutError(f"Flink bounded job {job_id} is still unresolved")

    def cancel(self, job_id):
        return request(self.jobs, f"/jobs/{job_id}?mode=cancel", "PATCH")

    def stop(self, job_id, target, *, format_type=None):
        api = f"/jobs/{job_id}/savepoints"
        payload = {"targetDirectory": target, "drain": False}
        if format_type:
            payload["formatType"] = format_type
        token = request(self.jobs, f"/jobs/{job_id}/stop", "POST", payload)["request-id"]
        deadline = time.monotonic() + 300
        while time.monotonic() < deadline:
            payload = request(self.jobs, f"{api}/{token}")
            if payload["status"]["id"] == "COMPLETED":
                operation = payload["operation"]
                if operation.get("location"):
                    return operation["location"]
                raise FlinkError("stop with savepoint", "failed")
            time.sleep(2)
        raise TimeoutError(f"Savepoint operation {token} still pending")
