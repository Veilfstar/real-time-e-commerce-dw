"""Exercise critical-price incident handling in a dedicated MySQL scenario."""
import argparse
import json
import os
from uuid import uuid4

from . import control, quality
from .compatibility import admin
from .warehouse import identifier


def drill(scenario):
    original = identifier(os.environ["CONTROL_DATABASE"])
    scenario = identifier(scenario)
    if not original.endswith("_test") or not scenario.endswith("_scenario"):
        raise ValueError("Quality drill requires isolated _test and _scenario databases")
    with admin(os.environ["MYSQL_HOST"], os.environ["MYSQL_PORT"], "root",
               os.environ["MYSQL_ROOT_PASSWORD"]) as mysql, mysql.cursor() as cursor:
        cursor.execute(f"CREATE DATABASE IF NOT EXISTS {scenario}")
        cursor.execute(f"GRANT SELECT, INSERT, UPDATE, CREATE, CREATE TEMPORARY TABLES ON {scenario}.* TO %s@'%%'",
                       (os.environ["CONTROL_USER"],))

    os.environ["CONTROL_DATABASE"] = scenario
    try:
        return run_scenario(scenario)
    finally:
        os.environ["CONTROL_DATABASE"] = original


def run_scenario(scenario):
    rule = next(rule for rule in quality.RULES if rule.id == "Q04")
    run = uuid4().hex[:12]
    failed, passed = f"{run}-failed", f"{run}-passed"
    with control.connect() as mysql, mysql.cursor() as cursor:
        cursor.execute("CREATE TEMPORARY TABLE scenario_prices (price DECIMAL(10,2))")
        cursor.execute("INSERT INTO scenario_prices VALUES (-25.30)")

        def result():
            cursor.execute(f"""SELECT COUNT(*) AS checked,
                COUNT(CASE WHEN {rule.condition} THEN 1 END) AS failed FROM scenario_prices x""")
            row = cursor.fetchone()
            return dict(row, rule_id=rule.id, version=rule.version, asset=rule.asset,
                        status="FAIL" if row["failed"] else "PASS")

        bad_result = result()
        quality.persist(failed, failed, [bad_result])
        quality.persist(failed, failed, [bad_result])
        cursor.execute("SELECT id FROM quality_incident WHERE first_run=%s AND open_marker=1", (failed,))
        incident, = cursor.fetchall()
        operator, resolution = "scenario-operator", "Restored valid price and reran Q04"
        try:
            quality.close_incident(incident["id"], failed, operator, resolution)
        except ValueError as error:
            rejected = str(error)
        else:
            raise RuntimeError("Incident closed without passing recheck")
        cursor.execute("UPDATE scenario_prices SET price=25.30")
        good_result = result()
        quality.persist(passed, passed, [good_result])
        closed = quality.close_incident(incident["id"], passed, operator, resolution)
        if quality.close_incident(incident["id"], passed, operator, resolution) != closed:
            raise RuntimeError("Repeated closure changed the incident")
        cursor.execute("SELECT first_run,last_failed_run,closed_by,resolution_run FROM quality_incident WHERE id=%s",
                       (incident["id"],))
        recorded = cursor.fetchone()
    if bad_result["failed"] != 1 or good_result["failed"] != 0 or recorded != {
        "first_run": failed, "last_failed_run": failed, "closed_by": operator, "resolution_run": passed
    }:
        raise RuntimeError("Quality incident evidence differs from expected results")
    return {"scenario": scenario, "failed": bad_result, "passed": good_result, "premature_closure": rejected,
            "duplicate_failed_run_kept_one_incident": True, "closure": closed, "audit": recorded}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("scenario_database")
    args = parser.parse_args()
    print(json.dumps(drill(args.scenario_database), indent=2))
