"""Verify OpenMetadata's native governance role permissions on a restored test catalog."""
import argparse
import base64
import json
import os
import re
import secrets
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen


ENDPOINT = "http://127.0.0.1:28585/api/v1"


def request(path, method="GET", payload=None, token=None):
    headers = {"Content-Type": "application/json-patch+json" if method == "PATCH" else "application/json"}
    if token:
        headers["Authorization"] = "Bearer " + token
    req = Request(ENDPOINT + path, data=json.dumps(payload).encode() if payload is not None else None,
                  headers=headers, method=method)
    try:
        with urlopen(req, timeout=25) as reply:
            return reply.status, json.loads(reply.read() or b"{}")
    except HTTPError as error:
        return error.code, {}


def require(status, expected, operation):
    if status not in expected:
        raise RuntimeError(f"{operation} returned HTTP {status}")


def login(email, password):
    payload = {"email": email, "password": base64.b64encode(password.encode()).decode()}
    status, response = request("/users/login", "POST", payload)
    require(status, {200}, "Login")
    return response["accessToken"]


def verify(run_id):
    admin = login(os.environ["OPENMETADATA_RESTORE_ADMIN_EMAIL"], os.environ["OPENMETADATA_RESTORE_ADMIN_PASSWORD"])
    status, cases = request("/dataQuality/testCases?limit=100", token=admin)
    require(status, {200}, "List restored cases")
    fixture = next(case for case in cases["data"] if not case.get("deleted"))
    target = "/dataQuality/testCases/" + fixture["id"]
    actors = {}
    for actor, can_edit in (("reader", False), ("governance", True)):
        policy_name = f"{run_id}_{actor}_policy"
        role_name = f"{run_id}_{actor}_role"
        rules = [{"name": "inspect_case", "effect": "allow", "resources": ["testCase"], "operations": ["ViewAll"]},
                 {"name": "edit_test_case", "effect": "allow" if can_edit else "deny",
                  "resources": ["testCase"], "operations": ["EditAll"]}]
        status, _ = request("/policies", "POST", {"name": policy_name, "rules": rules}, admin)
        require(status, {201}, "Create isolated policy")
        status, role = request("/roles", "POST", {"name": role_name, "policies": [policy_name]}, admin)
        require(status, {201}, "Create isolated role")
        name = f"{run_id}_{actor}"
        email, password = f"{name}@open-metadata.org", secrets.token_urlsafe(16) + "ABC1!z"
        status, _ = request("/users", "POST", {"name": name, "email": email, "isBot": False, "isAdmin": False,
                            "roles": [role["id"]], "createPasswordType": "ADMIN_CREATE",
                            "password": password, "confirmPassword": password}, admin)
        require(status, {201}, "Create isolated user")
        actors[actor] = login(email, password)

    report = {"run_id": run_id, "test_case_id": fixture["id"], "checks": []}
    write = [{"op": "add", "path": "/description", "value": f"Isolated permission rehearsal {run_id}"}]
    for actor, token in actors.items():
        status, _ = request(target, token=token)
        report["checks"].append({"actor": actor, "operation": "read_test_case", "http": status, "matched": status == 200})
        status, _ = request(target, "PATCH", write, token)
        expected = 200 if actor == "governance" else 403
        report["checks"].append({"actor": actor, "operation": "edit_description", "http": status, "matched": status == expected})
    status, result = request(target, token=admin)
    report["checks"].append({"actor": "admin", "operation": "read_back_edit", "http": status,
                             "updated_by": result.get("updatedBy"),
                             "matched": status == 200 and result.get("description") == write[0]["value"]
                             and result.get("updatedBy") == f"{run_id}_governance"})
    report["status"] = "PASS" if all(row["matched"] for row in report["checks"]) else "FAILED"
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if not re.fullmatch(r"[a-z][a-z0-9]{2,19}", args.run_id) or args.output.exists():
        parser.error("Use a new lowercase isolated ID and output path")
    evidence = verify(args.run_id)
    with args.output.open("x", encoding="utf-8") as report:
        json.dump(evidence, report, indent=2)
        report.write("\n")
    print(json.dumps(evidence, indent=2))
    if evidence["status"] != "PASS":
        raise SystemExit(20)
