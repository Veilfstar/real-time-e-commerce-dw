"""Publish live warehouse schemas and declared lineage to OpenMetadata."""
import argparse
import json
import os
import re
from datetime import timezone
from urllib.parse import quote, urlencode
from urllib.request import Request, urlopen

from . import control, semantic, warehouse
from .flink import Flink, FlinkError
from .model import MODELS
from .replay import connect as mysql_connection
from .source import TABLES

SOURCE_EDGES = {"ods." + spec["asset"]: ["mysql." + name] for name, spec in TABLES.items()}
SOURCE_EDGES["audit.replay_event"] = ["mysql.replay_event"]
ADS_EDGES = {
    "ads_trade_daily_report": ["dws_trade_order_1d", "dws_trade_amount_1d"],
    "ads_product_sales_rank": ["dws_trade_product_1d"],
    "ads_category_sales_rank": ["dws_trade_category_1d"],
    "ads_seller_performance": ["dws_trade_seller_1d"],
    "ads_replay_overview": ["dws_replay_ingest_1min"],
    "ads_payment_analysis": ["dws_payment_type_1d"],
    "ads_customer_value": ["dws_customer_lifetime"],
    "ads_customer_rfm": ["dws_customer_trade_1d"],
    "ads_logistics_analysis": ["dws_logistics_region_1d"],
    "ads_review_analysis": ["dws_review_order_1d"],
    "ads_trade_region": ["dws_trade_region_1d"],
}
FIELD_EDGES = {
    ("ods.ods_trade_order", "dwd.dwd_trade_order"): {
        "order_id": ["order_id"], "order_status": ["order_status"],
        "biz_date": ["order_purchase_timestamp"], "business_time": ["order_purchase_timestamp"],
    },
    ("dim.dim_customer", "dwd.dwd_trade_order"): {
        "customer_unique_id": ["customer_unique_id"], "customer_state": ["customer_state"],
    },
    ("ods.ods_trade_order_item", "dwd.dwd_trade_order_item"): {
        "order_id": ["order_id"], "order_item_id": ["order_item_id"],
        "price": ["price"], "freight_value": ["freight_value"], "product_id": ["product_id"],
        "seller_id": ["seller_id"],
    },
    ("dwd.dwd_trade_order", "dwd.dwd_trade_order_item"): {
        field: [field] for field in ("order_status", "biz_date", "customer_state")
    },
    ("dim.dim_product", "dwd.dwd_trade_order_item"): {"category_code": ["category_code"]},
    ("ods.ods_product", "dim.dim_product"): {"product_id": ["product_id"]},
}
for ref, model in MODELS.items():
    if model.layer != "dws" or not model.name.startswith("dws_trade_"):
        continue
    if model.inputs == ("dwd.dwd_trade_order_item",):
        FIELD_EDGES[(model.inputs[0], ref)] = {
            name: fields for name, fields in {
                "biz_date": ["biz_date"], "product_id": ["product_id"], "category_code": ["category_code"],
                "seller_id": ["seller_id"], "item_amount": ["price"], "freight_amount": ["freight_value"],
                "delivered_item_amount": ["price", "order_status"], "item_line_count": ["order_item_id"],
                "seller_order_count": ["order_id"]
            }.items() if name in model.columns
        }
FIELD_EDGES[("dwd.dwd_trade_order", "dws.dws_trade_order_1d")] = {
    "biz_date": ["biz_date"], "order_count": ["order_id"],
    "delivered_order_count": ["order_status", "order_id"], "canceled_order_count": ["order_status", "order_id"]
}


def graph():
    return {
        **SOURCE_EDGES, **{ref: list(model.inputs) for ref, model in MODELS.items()},
        **{"ads." + model.name: [model.ref] for model in MODELS.values() if model.layer == "dws"},
        **{"ads." + view: ["ads." + name for name in inputs] for view, inputs in ADS_EDGES.items()},
    }


def impact(ref):
    edges = graph()
    visited = set()
    pending = [ref]
    while pending:
        parent = pending.pop()
        for child, sources in edges.items():
            if parent in sources and child not in visited:
                visited.add(child)
                pending.append(child)
    return sorted(visited)


def lineage(metric):
    relation = semantic.METRICS[metric].relation
    root = {"customer_period": "ads.dws_customer_trade_1d"}.get(relation, relation)
    if "." not in root:
        root = "ads." + root
    edges = graph()
    visited = {}
    pending = [root]
    while pending:
        child = pending.pop()
        if child not in visited:
            visited[child] = edges.get(child, [])
            pending.extend(visited[child])
    return visited


def publish_request(path, payload, method="PUT"):
    base = os.environ["OPENMETADATA_URL"].rstrip("/")
    headers = {"Authorization": "Bearer " + os.environ["OPENMETADATA_TOKEN"], "Content-Type": "application/json"}
    request = Request(base + "/api/v1/" + path, data=json.dumps(payload).encode() if payload else None,
                      headers=headers, method=method)
    with urlopen(request, timeout=30) as response:
        return json.loads(response.read() or b"{}")


def column_type(flink_type):
    base = flink_type.upper().split("(")[0].split(" ")[0]
    return {"STRING": "STRING", "INT": "INT", "BIGINT": "BIGINT", "DECIMAL": "DECIMAL",
            "DATE": "DATE", "TIMESTAMP": "TIMESTAMP", "DATETIME": "TIMESTAMP",
            "VARCHAR": "VARCHAR", "CHAR": "CHAR", "TEXT": "TEXT", "JSON": "JSON",
            "SMALLINT": "SMALLINT", "TINYINT": "TINYINT", "DOUBLE": "DOUBLE",
            "DATEV2": "DATE", "DATETIMEV2": "TIMESTAMP", "DECIMALV3": "DECIMAL",
            "TIMESTAMP_LTZ": "TIMESTAMP", "BINARY": "BINARY", "VARBINARY": "VARBINARY"}.get(base, "UNKNOWN")


def describe_column(name, sql_type, length=None):
    kind = column_type(sql_type)
    record = {"name": name, "dataType": kind, "dataTypeDisplay": sql_type}
    if kind in {"VARCHAR", "CHAR", "BINARY", "VARBINARY"}:
        declared = re.search(r"\((\d+)\)", sql_type)
        if length and length > 0:
            record["dataLength"] = int(length)
        elif declared:
            record["dataLength"] = int(declared[1])
        elif kind == "VARCHAR":
            record["dataType"] = "STRING"
        else:
            raise ValueError(f"Declared width required for {name}: {sql_type}")
    return record


def create_namespace(service, db, layers, service_type):
    publish_request("services/databaseServices", {
        "name": service, "serviceType": service_type,
        "description": "Olist ecommerce metadata collected by the platform",
    })
    database = publish_request("databases", {"name": db, "service": service})["fullyQualifiedName"]
    return {layer: publish_request("databaseSchemas", {"name": layer, "database": database})["fullyQualifiedName"]
            for layer in layers}


def bootstrap_mysql(batch):
    service, database, layer = os.environ["OPENMETADATA_MYSQL_SCHEMA_FQN"].split(".")
    schema = create_namespace(service, database, [layer], "Mysql")[layer]
    names = [name for name, spec in TABLES.items() if spec["batch"] <= batch]
    names.append("replay_event")
    with mysql_connection() as conn, conn.cursor() as cursor:
        for name in names:
            cursor.execute("""SELECT COLUMN_NAME,COLUMN_TYPE,CHARACTER_MAXIMUM_LENGTH FROM information_schema.COLUMNS
                              WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=%s ORDER BY ORDINAL_POSITION""", (name,))
            fields = cursor.fetchall()
            if not fields:
                raise ValueError(f"MySQL source table absent: {name}")
            publish_request("tables", {"name": name, "databaseSchema": schema,
                                      "columns": [describe_column(*entry) for entry in fields]})
    return len(names)


def register_doris(batch):
    service, database, layer = os.environ["OPENMETADATA_DORIS_SCHEMA_FQN"].split(".")
    schema = create_namespace(service, database, [layer], "Doris")[layer]
    expected = {model.name for model in MODELS.values() if model.layer == "dws" and model.batch <= batch}
    expected.update(view for view, inputs in ADS_EDGES.items() if set(inputs) <= expected)
    assets, fields = {}, {}
    with semantic.connect() as conn, conn.cursor() as cursor:
        for name in sorted(expected):
            cursor.execute("""SELECT COLUMN_NAME,COLUMN_TYPE,CHARACTER_MAXIMUM_LENGTH FROM information_schema.COLUMNS
                           WHERE TABLE_SCHEMA=%s AND TABLE_NAME=%s ORDER BY ORDINAL_POSITION""",
                           (os.environ["DORIS_DATABASE"], name))
            columns = cursor.fetchall()
            if not columns:
                raise ValueError(f"Doris serving asset absent: {name}")
            ref = f"ads.{name}"
            fields[ref] = {col["COLUMN_NAME"] for col in columns}
            assets[ref] = publish_request("tables", {
                "name": name, "databaseSchema": schema, "tableType": "View" if name in warehouse.ADS_VIEWS else "Regular",
                "columns": [describe_column(col["COLUMN_NAME"], col["COLUMN_TYPE"], col["CHARACTER_MAXIMUM_LENGTH"])
                            for col in columns],
            })
    return assets, fields


def publish(batch):
    """Upsert Paimon tables using live DESCRIBE results, then publish verified edges."""
    prefix = os.environ["OPENMETADATA_LAKE_DB_FQN"]
    lake_refs = {
        **{"ods." + spec["asset"]: spec["key"] for spec in TABLES.values() if spec["batch"] <= batch},
        **{ref: entry.key for ref, entry in MODELS.items() if entry.batch <= batch},
        "audit.replay_event": ("event_id",),
    }
    flink = Flink()
    entities, columns = {}, {}
    with flink.session() as session:
        for statement in warehouse.catalog():
            flink.sql(session, statement)
        for ref, keys in lake_refs.items():
            layer, name = ref.split(".")
            described = flink.sql(session, f"DESCRIBE {ref}")["rows"]
            if not described or not set(keys) <= {row[0] for row in described}:
                raise ValueError(f"{ref}: live schema does not match declared grain")
            entities[ref] = publish_request("tables", {
                "name": name, "databaseSchema": f"{prefix}.{layer}",
                "description": "Primary key: " + ", ".join(keys),
                "columns": [describe_column(row[0], row[1]) for row in described],
            })
            columns[ref] = {row[0] for row in described}
    if os.getenv("OPENMETADATA_DORIS_SCHEMA_FQN"):
        serving, serving_columns = register_doris(batch)
        entities.update(serving)
        columns.update(serving_columns)
    count = 0
    for destination, upstream in graph().items():
        if destination not in entities:
            continue
        for source in upstream:
            if source not in entities:
                if not source.startswith("mysql."):
                    continue
                fqn = os.environ["OPENMETADATA_MYSQL_SCHEMA_FQN"] + "." + source.split(".")[1]
                entities[source] = publish_request("tables/name/" + quote(fqn, safe=""), None, method="GET")
                columns[source] = {entry["name"] for entry in entities[source]["columns"]}
            mapping = FIELD_EDGES.get((source, destination))
            if mapping is None and (source.startswith("mysql.") or destination.startswith("ads.")):
                mapping = {field: [field] for field in sorted(columns[source] & columns[destination])}
            info = []
            for field, inputs in (mapping or {}).items():
                if field not in columns[destination] or not set(inputs) <= columns[source]:
                    raise ValueError(f"Invalid field lineage: {source} → {destination}.{field}")
                info.append({"fromColumns": [entities[source]["fullyQualifiedName"] + "." + col for col in inputs],
                             "toColumn": entities[destination]["fullyQualifiedName"] + "." + field})
            edge = {"fromEntity": {"id": entities[source]["id"], "type": "table"},
                    "toEntity": {"id": entities[destination]["id"], "type": "table"}}
            if info:
                edge["lineageDetails"] = {"columnsLineage": info}
            publish_request("lineage", {"edge": edge})
            count += 1
    return {"tables": len(lake_refs), "serving_assets": sum(ref.startswith("ads.") for ref in entities), "edges": count}


def bootstrap(batch):
    service, db = os.environ["OPENMETADATA_LAKE_DB_FQN"].split(".")
    create_namespace(service, db, warehouse.LAYERS[:-1], "CustomDatabase")
    return {"sources": bootstrap_mysql(batch), **publish(batch)}


def flink_run_payload(job_key, instance, flink):
    renderer, target = control.job_catalog()[job_key]
    job_id = instance.get("flink_job_id")
    if not job_id:
        raise ValueError("Expected a registered Flink job instance")
    lake = os.environ["OPENMETADATA_LAKE_DB_FQN"] + "."
    if renderer == warehouse.sync:
        inputs = [lake + target]
        output = os.environ["OPENMETADATA_DORIS_SCHEMA_FQN"] + "." + MODELS[target].name
    elif renderer == warehouse.cdc:
        inputs = [os.environ["OPENMETADATA_MYSQL_SCHEMA_FQN"] + "." + target]
        output = lake + ("audit.replay_event" if target == "replay_event" else "ods." + TABLES[target]["asset"])
    else:
        inputs = [lake + asset for asset in MODELS[target].inputs]
        output = lake + target
    try:
        status = flink.status(job_id)["state"]
        observation = "FLINK_REST"
    except FlinkError as error:
        if error.status != 404:
            raise
        status = instance["status"] if instance["status"] in control.TERMINAL else "UNKNOWN"
        observation = "REGISTRY_ONLY"
    execution_status = {"FINISHED": "Successful", "FAILED": "Failed", "CANCELED": "Skipped"}.get(status, "Pending")
    return {"timestamp": int(instance["requested_at"].replace(tzinfo=timezone.utc).timestamp() * 1000),
            "executionId": job_id, "executionStatus": execution_status,
            "taskStatus": [{"name": job_key, "executionStatus": execution_status, "taskId": job_id}],
            "parameters": {"flink_state": status, "state_source": observation,
                           "registry_state": instance["status"], "release_version": instance["release_version"]},
            "inputs": [{"datasetFQN": fqn} for fqn in inputs], "outputs": [{"datasetFQN": output}]}


def publish_run(job_key, payload, service, verified_assets):
    assets = {entry["datasetFQN"] for side in ("inputs", "outputs") for entry in payload[side]}
    for fqn in sorted(assets - verified_assets):
        publish_request("tables/name/" + quote(fqn, safe=""), None, method="GET")
        verified_assets.add(fqn)
    pipeline = publish_request("pipelines", {"service": service, "name": job_key,
                                             "tasks": [{"name": job_key, "taskType": "Flink SQL"}]})
    pipeline_fqn = pipeline["fullyQualifiedName"]
    path = "pipelines/" + quote(pipeline_fqn, safe="") + "/status"
    publish_request(path, payload)
    timestamp = payload["timestamp"]
    boundary = urlencode({"startTs": timestamp - 1, "endTs": timestamp + 1})
    statuses = publish_request(path + "?" + boundary, None, method="GET")["data"]
    saved = next((entry for entry in statuses if entry.get("executionId") == payload["executionId"]), None)
    if (not saved or saved["executionStatus"] != payload["executionStatus"]
            or saved.get("parameters") != payload["parameters"]
            or any({record["datasetFQN"] for record in saved.get(side, [])} !=
                   {record["datasetFQN"] for record in payload[side]} for side in ("inputs", "outputs"))):
        raise RuntimeError(f"{pipeline_fqn}: stored instance or datasets differ from the Flink evidence")
    return {"pipeline": pipeline_fqn, **payload}


def publish_flink_runs(job_keys):
    flink = Flink()
    with control.connect() as connection, connection.cursor() as cursor:
        instances = {key: control.active(cursor, key) or {} for key in job_keys}
    absent = [key for key, instance in instances.items() if not instance.get("flink_job_id")]
    if absent:
        raise ValueError("Missing registered Flink job IDs: " + ", ".join(absent))
    payloads = {key: flink_run_payload(key, instance, flink) for key, instance in instances.items()}
    service = publish_request("services/pipelineServices", {"name": "olist_flink", "serviceType": "Flink"})
    assets = set()
    return {key: publish_run(key, payload, service["fullyQualifiedName"], assets) for key, payload in payloads.items()}


def publish_flink_run(job_key):
    return publish_flink_runs([job_key])[job_key]


def publish_glossary():
    terms = {
        "order_count": "Count at order grain, including orders without item details.",
        "item_amount": "Sum of line price in BRL across all order statuses. Excludes freight.",
        "delivered_item_amount": "Sum of line price in BRL for orders in their final delivered state.",
        "freight_amount": "Sum of freight value in BRL at order line grain.",
        "buyer_count": "Distinct customer_unique_id for delivered orders in the queried period.",
        "payment_amount": "Sum of source payment records in BRL, grouped by associated order date.",
        "reviewed_order_count": "Distinct reviewed order IDs in the queried review date range.",
        "replay_ingest_count": "Order records committed by replay at actual processing time.",
    }
    glossary = publish_request("glossaries", {
        "name": "olist_metrics", "displayName": "Olist ecommerce metrics",
        "description": "Operational definitions for the Olist lakehouse.",
    })["fullyQualifiedName"]
    for name, description in terms.items():
        publish_request("glossaryTerms", {"name": name, "description": description, "glossary": glossary})
    return {"glossary": glossary, "terms": len(terms)}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--batch", choices=("A", "B", "C"), default="A")
    parser.add_argument("--impact")
    parser.add_argument("--bootstrap", action="store_true")
    parser.add_argument("--glossary", action="store_true")
    runs = parser.add_mutually_exclusive_group()
    runs.add_argument("--flink-run", choices=sorted(control.job_catalog()))
    runs.add_argument("--flink-runs", action="store_true", help="Publish the registered instances for this batch")
    args = parser.parse_args()
    if args.flink_run:
        result = publish_flink_run(args.flink_run)
    elif args.flink_runs:
        result = publish_flink_runs(control.job_catalog(args.batch))
    elif args.glossary:
        result = publish_glossary()
    elif args.impact:
        result = impact(args.impact)
    else:
        result = bootstrap(args.batch) if args.bootstrap else publish(args.batch)
    print(json.dumps(result, indent=2))
