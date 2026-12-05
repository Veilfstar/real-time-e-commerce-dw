"""Verify native DolphinScheduler read and write project grants in isolated projects."""
import argparse
import json
import os
import re
import secrets
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import urlsplit

from .alerts import SchedulerAPI


def verify(admin, run_id, tenant_code):
    if urlsplit(admin.base).hostname not in {"127.0.0.1", "localhost"}:
        raise ValueError("Project access drill requires the local test scheduler")
    tenant = next((row for row in admin.call("/tenants/list") if row["tenantCode"] == tenant_code), None)
    if not tenant:
        raise ValueError("The requested test tenant was not found")
    report = {"run_id": run_id, "tenant": tenant_code, "projects": {}, "checks": []}
    projects = {}
    for scope in ("dev", "release"):
        project = admin.call("/projects", {"projectName": f"access_{run_id}_{scope}",
                                           "description": "Isolated native permissions acceptance"})
        projects[scope] = project
        report["projects"][scope] = project["code"]

    users = {}
    for role in ("developer", "release_operator", "governance_operator"):
        name = f"{run_id}_{role}"
        password = secrets.token_urlsafe(15)
        user = admin.call("/users/create", {"userName": name, "userPassword": password, "tenantId": tenant["id"],
                                           "email": name + "@example.invalid", "state": 1})
        users[role] = (user["id"], name, password)
    for role, scope, endpoint in (
        ("developer", "dev", "/users/grant-project-by-code"),
        ("release_operator", "release", "/users/grant-project-by-code"),
        ("governance_operator", "release", "/users/grant-project-with-read-perm"),
    ):
        project = projects[scope]
        params = {"projectIds": project["id"]} if endpoint.endswith("read-perm") else {"projectCode": project["code"]}
        admin.call(endpoint, {"userId": users[role][0], **params})

    sessions = {role: SchedulerAPI(values[1:]) for role, values in users.items()}
    for role, scope, operation, expected in (
        ("developer", "dev", "read", True),
        ("developer", "release", "read", False),
        ("developer", "release", "write", False),
        ("release_operator", "release", "read", True),
        ("release_operator", "dev", "read", False),
        ("release_operator", "release", "write", True),
        ("governance_operator", "release", "read", True),
        ("governance_operator", "release", "write", False),
    ):
        project = projects[scope]
        path = f"/projects/{project['code']}"
        try:
            if operation == "read":
                http, payload = sessions[role].response(path)
            else:
                http, payload = sessions[role].response(path, {"projectName": project["name"],
                                                                "description": f"Permission verified by {role}"}, "PUT")
            native_code = payload["code"]
            allowed, denied = native_code == 0, native_code in {30001, 30002, 30003}
        except HTTPError as error:
            http, native_code = error.code, None
            allowed, denied = False, http == 403
        report["checks"].append({"role": role, "project": scope, "operation": operation, "http": http,
                                 "native_code": native_code, "matched": allowed if expected else denied})
    report["status"] = "PASS" if all(row["matched"] for row in report["checks"]) else "FAILED"
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--tenant", default=os.getenv("DS_TENANT"))
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if not re.fullmatch(r"[a-z][a-z0-9]{2,9}", args.run_id) or args.output.exists() or not args.tenant:
        parser.error("Use a new lowercase test ID, an existing tenant and a new report path")
    evidence = verify(SchedulerAPI(), args.run_id, args.tenant)
    with args.output.open("x", encoding="utf-8") as report:
        json.dump(evidence, report, indent=2)
        report.write("\n")
    print(evidence["status"])
    if evidence["status"] != "PASS":
        raise SystemExit(20)
