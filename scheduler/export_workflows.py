"""Export and verify DolphinScheduler project workflows using the native format."""
import argparse
import hashlib
import json
import os
import re
from pathlib import Path
from urllib.parse import urlencode

from ecommerce.deploy import topology
from .alerts import SchedulerAPI
from .workflows import definitions, worker_command


def export(api, project, batch, imported=False):
    query = urlencode({"pageNo": 1, "pageSize": 100, "searchVal": project})
    projects = api.call(f"/projects?{query}")["totalList"]
    matches = [row for row in projects if row["name"] == project]
    if len(matches) != 1:
        raise ValueError("The selected DolphinScheduler project could not be found by its exact name")
    project_code = matches[0]["code"]
    path = f"/projects/{project_code}/process-definition"
    expected = {name if batch == "A" else f"{name}_{batch}": steps for name, steps in definitions(batch).items()}
    names = expected.keys()
    selected = {}
    for name in sorted(names):
        query = urlencode({"pageNo": 1, "pageSize": 100, "searchVal": name})
        suffix = r"_import_[0-9]{17}" if imported else ""
        pattern = re.compile(re.escape(name) + suffix)
        matches = [row for row in api.call(f"{path}?{query}")["totalList"] if pattern.fullmatch(row["name"])]
        if len(matches) == 1:
            selected[name] = matches[0]
    if missing := names - selected.keys():
        raise RuntimeError("Missing registered workflows: " + ", ".join(sorted(missing)))
    _, native = api.raw_response(f"{path}/batch-export", {"codes": ",".join(str(selected[name]["code"])
                                                                            for name in sorted(names))})
    exported = json.loads(native)
    if not isinstance(exported, list) or len(exported) != len(names):
        raise RuntimeError("Native export did not contain the requested set of workflows")
    by_native_name = {row["name"]: name for name, row in selected.items()}
    results = {}
    for dag in exported:
        workflow = dag["processDefinition"]
        native_name, code = workflow["name"], workflow["code"]
        name = by_native_name.get(native_name)
        if (name in results or name is None or code != selected[name]["code"]
                or workflow["projectCode"] != project_code):
            raise RuntimeError("Export contains an unexpected workflow")
        tasks = dag["taskDefinitionList"]
        graph = {row["code"]: set() for row in tasks}
        if not graph or len(graph) != len(tasks):
            raise RuntimeError(f"Workflow has missing or duplicate task codes: {name}")
        relations = dag["processTaskRelationList"]
        for edge in relations:
            source, target = edge["preTaskCode"], edge["postTaskCode"]
            if target not in graph or (source and source not in graph):
                raise RuntimeError(f"Workflow contains a dangling task relation: {name}")
            if source:
                graph[target].add(source)
        if set(graph) != {edge["postTaskCode"] for edge in relations}:
            raise RuntimeError(f"Workflow contains tasks absent from its scheduler graph: {name}")
        list(topology(graph))
        task_names = {row["code"]: row["name"] for row in tasks}
        expected_graph = {task: set(dependencies) for task, _, dependencies in expected[name]}
        native_graph = {task_names[code]: {task_names[dep] for dep in dependencies}
                        for code, dependencies in graph.items()}
        expected_scripts = {task: worker_command(command).strip() for task, command, _ in expected[name]}
        native_scripts = {row["name"]: row["taskParams"].get("rawScript", "").strip() for row in tasks}
        results[name] = {"code": code, "version": workflow["version"], "tasks": len(tasks),
                         "native_name": native_name,
                         "dependencies": sum(map(len, graph.values())), "scheduled": dag.get("schedule") is not None,
                         "graph_matches_source": native_graph == expected_graph,
                         "scripts_match_source": native_scripts == expected_scripts}
    matches_source = all(row["graph_matches_source"] and row["scripts_match_source"] for row in results.values())
    return native, {"status": "PASS", "project": project, "project_code": project_code, "batch": batch,
                    "matches_source": matches_source,
                    "workflows": results, "sha256": hashlib.sha256(native).hexdigest()}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", default=os.getenv("DS_PROJECT"))
    parser.add_argument("--batch", choices=("A", "B", "C"), default="A")
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--report", required=True, type=Path)
    parser.add_argument("--require-current", action="store_true")
    parser.add_argument("--imported", action="store_true", help="Verify names with a native import suffix")
    args = parser.parse_args()
    if not args.project or args.output.resolve() == args.report.resolve() or args.output.exists() or args.report.exists():
        parser.error("Select a project and two distinct new paths")
    native, evidence = export(SchedulerAPI(), args.project, args.batch, args.imported)
    with args.output.open("xb") as stream:
        stream.write(native)
    with args.report.open("x", encoding="utf-8") as stream:
        json.dump(evidence, stream, indent=2)
        stream.write("\n")
    print(json.dumps({"workflows": len(evidence["workflows"]), "sha256": evidence["sha256"]}))
    if args.require_current and not evidence["matches_source"]:
        raise SystemExit(20)


if __name__ == "__main__":
    main()
