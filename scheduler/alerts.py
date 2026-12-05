"""Configure DolphinScheduler's native HTTP failure notification for the local receiver."""
import argparse
import json
import os
import re
import subprocess
import time
from datetime import datetime, timezone
from http.cookiejar import CookieJar
from urllib.parse import urlencode
from urllib.request import HTTPCookieProcessor, Request, build_opener
from uuid import uuid4


RECEIVER = "http://alert-receiver:8080/scheduler-alerts"


class SchedulerAPI:
    def __init__(self, credentials=None):
        self.base = os.getenv("DS_API_URL", "http://127.0.0.1:12345/dolphinscheduler").rstrip("/")
        self.opener = build_opener(HTTPCookieProcessor(CookieJar()))
        self.headers = {}
        if credentials is None and (token := os.getenv("DS_ADMIN_TOKEN")):
            self.headers["token"] = token
        else:
            user, password = credentials or (os.environ["DS_ADMIN_USER"], os.environ["DS_ADMIN_PASSWORD"])
            session = self.call("/login", {"userName": user, "userPassword": password})
            self.headers["sessionId"] = session["sessionId"]

    def raw_response(self, path, data=None, method=None):
        body = urlencode(data).encode() if data is not None else None
        request = Request(self.base + path, data=body, headers=self.headers, method=method)
        with self.opener.open(request, timeout=20) as response:
            return response.status, response.read()

    def response(self, path, data=None, method=None):
        status, body = self.raw_response(path, data, method)
        return status, json.loads(body)

    def call(self, path, data=None, method=None):
        _, result = self.response(path, data, method)
        if result["code"] != 0:
            raise RuntimeError(f"DolphinScheduler {path} returned code {result['code']}")
        return result.get("data")


def configure(api, name):
    plugins = api.call("/ui-plugins/query-by-type?pluginType=ALERT")
    plugin = next(item for item in plugins if item["pluginName"] == "Http")
    definitions = json.loads(api.call(f"/ui-plugins/{plugin['id']}")["pluginParams"])
    values = {"url": RECEIVER, "requestType": "POST", "headerParams": '{"Content-Type":"application/json"}',
              "bodyParams": "{}", "contentField": "content", "timeout": 10}
    if not values.keys() <= {field["field"] for field in definitions}:
        raise RuntimeError("The installed HTTP alert plugin has incompatible parameters")
    parameters = [dict(field, value=values[field["field"]]) for field in definitions if field["field"] in values]
    instances = api.call("/alert-plugin-instances/list")
    instance = next((row for row in instances if row["instanceName"] == name), None)
    if instance is None:
        instance = api.call("/alert-plugin-instances", {"pluginDefineId": plugin["id"], "instanceName": name,
                            "instanceType": "NORMAL", "warningType": "FAILURE",
                            "pluginInstanceParams": json.dumps(parameters)})
    else:
        current = api.call(f"/alert-plugin-instances/{instance['id']}")
        settings = json.loads(current["pluginInstanceParams"])
        if (current["pluginDefineId"] != plugin["id"] or current["warningType"] != "FAILURE"
                or any(str(settings.get(key)) != str(value) for key, value in values.items())):
            raise RuntimeError("The named alert plugin already exists with different settings")

    group = next((row for row in api.call("/alert-groups/list") if row["groupName"] == name), None)
    if group is None:
        group = api.call("/alert-groups", {"groupName": name, "alertInstanceIds": str(instance["id"]),
                         "description": "Lakehouse workflow failures to the private Compose receiver"})
    elif str(group["alertInstanceIds"]) != str(instance["id"]):
        raise RuntimeError("The named alert group is assigned to different plugin instances")
    return {"instance_id": instance["id"], "warning_group_id": group["id"], "receiver": RECEIVER}


def drill(api, project_code, group, quality_run=None, batch="A"):
    from pydolphinscheduler.tasks.shell import Shell
    from .workflows import existing_workflow, worker_command

    project = api.call(f"/projects/{project_code}")
    workflow = ("drill_quality_notification_" if quality_run else "drill_failure_notification_") + uuid4().hex[:10]
    if quality_run:
        if not re.fullmatch(r"[a-zA-Z0-9_-]{1,64}", quality_run) or batch not in {"A", "B", "C"}:
            raise ValueError("Use a persisted quality run ID and batch")
        task_name = "quality_gate"
        task_command = worker_command(
            f"ecommerce.quality --gate --require-reconciled --batch {batch} --run-id {quality_run}")
    else:
        task_name, task_command = "intentional_failure", "exit 7"
    started = datetime.now(timezone.utc).isoformat()
    with existing_workflow(name=workflow, project=project["name"], tenant=os.environ["DS_TENANT"],
                           user=os.environ["DS_USER"], release_state="online",
                           warning_type="FAILURE", warning_group_id=group) as process:
        failed = Shell(name=task_name, command=task_command)
        downstream = Shell(name="blocked_downstream", command="exit 0")
        failed >> downstream
        code = process.submit()
        process.start()

    instances = f"/projects/{project_code}/process-instances"
    query = urlencode({"pageNo": 1, "pageSize": 10, "searchVal": workflow})
    deadline = time.monotonic() + 140
    while time.monotonic() < deadline:
        recent = api.call(f"{instances}?{query}")["totalList"]
        run = next((row for row in recent if row.get("processDefinitionCode") == code), None)
        if not run or run["state"] != "FAILURE":
            time.sleep(3)
            continue
        tasks = api.call(f"{instances}/{run['id']}/tasks")["taskList"]
        if [(task["name"], task["state"]) for task in tasks] != [(task_name, "FAILURE")]:
            raise RuntimeError("Unexpected tasks ran after the intentional failure")
        logs = subprocess.check_output(["docker", "logs", "--since", started, "ecommerce-lakehouse-alert-receiver-1"],
                                       text=True, timeout=20)
        for line in logs.splitlines():
            if not line.startswith("{"):
                continue
            receipt = json.loads(line)
            if receipt.get("source") == "dolphinscheduler" and any(
                    row.get("processInstanceName", row.get("processName")) == run["name"]
                    or str(row.get("processInstanceId", row.get("processId"))) == str(run["id"])
                    for row in receipt["records"]):
                result = {"workflow": workflow, "quality_run": quality_run, "definition_code": code,
                          "instance_id": run["id"], "state": run["state"], "failed_task_id": tasks[0]["id"],
                          "warning_group_id": group, "blocked_task": "blocked_downstream", "delivery": receipt}
                if quality_run:
                    logfile = tasks[0]["logPath"]
                    if not re.fullmatch(r"/opt/dolphinscheduler/logs/[0-9/]+\.log", logfile):
                        raise RuntimeError("Unexpected scheduler task log path")
                    output = subprocess.check_output(
                        ["docker", "exec", "ecommerce-lakehouse-scheduler-acceptance", "cat", logfile],
                        text=True, timeout=20)
                    gate = re.search(r'"critical_failures"\s*:\s*\[([^]]+)\]', output)
                    rules = re.findall(r'"(Q[0-9]{2})"', gate[1]) if gate else []
                    if not rules:
                        raise RuntimeError("The workflow did not fail due to a critical quality finding")
                    result["critical_failures"] = rules
                return result
        time.sleep(3)
    raise RuntimeError(f"No matching failure notification received for workflow {workflow}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--name", default="lakehouse_workflow_failures")
    parser.add_argument("--drill-project-code", type=int, help="Run a deliberately failing workflow in a test project")
    parser.add_argument("--drill-quality-run", help="Replay the gate for a persisted failing quality run")
    parser.add_argument("--batch", choices=("A", "B", "C"), default="A")
    args = parser.parse_args()
    if args.drill_quality_run and not args.drill_project_code:
        parser.error("--drill-quality-run requires --drill-project-code")
    api = SchedulerAPI()
    configured = configure(api, args.name)
    result = (drill(api, args.drill_project_code, configured["warning_group_id"], args.drill_quality_run, args.batch)
              if args.drill_project_code else configured)
    print(json.dumps(result, indent=2))
