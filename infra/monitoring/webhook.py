"""Receive Alertmanager deliveries on the private Compose network."""
import json
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


SCHEDULER_FIELDS = (
    "projectId", "projectCode", "projectName", "processId", "processInstanceId", "processName",
    "processInstanceName", "processType", "processDefinitionCode", "processState",
    "taskId", "taskInstanceId", "taskName", "taskState", "state", "status",
)


def scheduler_alert(message):
    # DolphinScheduler 3.2.x HTTP appends its original JSON as a string field.
    rows = message["content"]
    if isinstance(rows, str):
        rows = json.loads(rows)
    if not isinstance(rows, list) or not rows or any(not isinstance(row, dict) for row in rows):
        raise ValueError("invalid scheduler alert delivery")
    return [{key: row[key] for key in SCHEDULER_FIELDS if isinstance(row.get(key), (str, int))}
            for row in rows]


class Receiver(BaseHTTPRequestHandler):
    def do_POST(self):
        if self.path not in {"/alerts", "/scheduler-alerts"}:
            self.send_error(404)
            return
        try:
            size = int(self.headers.get("Content-Length", 0))
            if not 0 < size <= 1048576:
                self.send_error(413)
                return
            message = json.loads(self.rfile.read(size))
            if self.path == "/scheduler-alerts":
                records = scheduler_alert(message)
                print(json.dumps({"received_at": datetime.now(timezone.utc).isoformat(),
                                  "source": "dolphinscheduler", "records": records}), flush=True)
                body = b'{"accepted":true}'
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return
            status = message["status"]
            if status not in {"firing", "resolved"} or not isinstance(message["alerts"], list):
                raise ValueError("invalid alert delivery")
            alerts = [
                {"labels": alert["labels"], "status": alert["status"],
                 "starts_at": alert["startsAt"], "ends_at": alert["endsAt"]}
                for alert in message["alerts"]
            ]
        except (TypeError, ValueError, KeyError):
            self.send_error(400)
            return
        print(json.dumps({"received_at": datetime.now(timezone.utc).isoformat(),
                          "status": status, "alerts": alerts}), flush=True)
        self.send_response(204)
        self.end_headers()


if __name__ == "__main__":
    ThreadingHTTPServer(("0.0.0.0", 8080), Receiver).serve_forever()
