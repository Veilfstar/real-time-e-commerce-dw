"""Render deployable Flink/Paimon and Doris statements from the asset contract."""
import argparse
import os
import re
from datetime import date, timedelta

from .model import MODELS
from .source import COORDINATE, INTEGER, MONEY, TIME, TABLES, columns

LAYERS = ("ods", "dim", "dwd", "dws", "quality", "audit", "staging")
REPLAY_COLUMNS = {
    "event_id": "STRING", "run_id": "STRING", "scenario_id": "STRING", "source_table": "STRING",
    "source_record": "BIGINT", "replay_time": "TIMESTAMP(3)", "provenance": "STRING",
}
ADS_VIEWS = {
    "ads_product_sales_rank": "SELECT * FROM dws_trade_product_1d",
    "ads_category_sales_rank": "SELECT * FROM dws_trade_category_1d",
    "ads_seller_performance": "SELECT * FROM dws_trade_seller_1d",
    "ads_replay_overview": "SELECT * FROM dws_replay_ingest_1min",
    "ads_payment_analysis": "SELECT * FROM dws_payment_type_1d",
    "ads_customer_value": "SELECT * FROM dws_customer_lifetime",
    "ads_logistics_analysis": "SELECT * FROM dws_logistics_region_1d",
    "ads_review_analysis": "SELECT * FROM dws_review_order_1d",
    "ads_trade_region": "SELECT * FROM dws_trade_region_1d",
    "ads_trade_daily_report": """
        SELECT o.biz_date,o.order_count,o.delivered_order_count,o.canceled_order_count,
               COALESCE(a.item_amount,0) AS item_amount,
               COALESCE(a.delivered_item_amount,0) AS delivered_item_amount,
               COALESCE(a.freight_amount,0) AS freight_amount,
               COALESCE(a.item_line_count,0) AS item_line_count
        FROM dws_trade_order_1d o LEFT JOIN dws_trade_amount_1d a ON o.biz_date=a.biz_date
    """,
}


def identifier(value):
    if not re.fullmatch(r"[A-Za-z_][A-Za-z_0-9]*", value):
        raise ValueError(f"Invalid SQL identifier: {value!r}")
    return value


def literal(value):
    return "'" + str(value).replace("'", "''") + "'"


def options(values):
    return ", ".join(f"{literal(key)}={literal(value)}" for key, value in values.items())


def catalog():
    # Use the configured Hive metastore for Paimon catalog metadata.
    name = identifier(os.environ["LAKEHOUSE_CATALOG"])
    opts = {"type": "paimon", "metastore": "hive", "uri": os.environ["HMS_URI"],
            "warehouse": os.environ["PAIMON_WAREHOUSE"]}
    return [f"CREATE CATALOG {name} WITH ({options(opts)})", f"USE CATALOG {name}"]


def flink_fields(table):
    types = {**dict.fromkeys(MONEY, "DECIMAL(18,2)"), **dict.fromkeys(COORDINATE, "DECIMAL(19,15)"),
             **dict.fromkeys(INTEGER, "INT"), **dict.fromkeys(TIME, "TIMESTAMP(3)")}
    return {field: types.get(field, "STRING") for field in columns(table)}


def key_columns(fields, key, enforce=False):
    body = [f"`{field}` {kind}" + (" NOT NULL" if field in key else "") for field, kind in fields.items()]
    if not enforce:
        body.append(f"PRIMARY KEY ({', '.join(key)}) NOT ENFORCED")
    return ", ".join(body)


TRADE_STREAMS = {
    "ods." + TABLES["orders"]["asset"], "ods." + TABLES["order_items"]["asset"],
    "dwd.dwd_trade_order", "dwd.dwd_trade_order_item", "dws.dws_trade_order_1d", "dws.dws_trade_amount_1d",
}


def fast_trade(ref):
    return (ref in TRADE_STREAMS and os.getenv("FLINK_TRADE_FAST_VISIBILITY") == "1"
            and os.getenv("MYSQL_DATABASE", "").endswith("_test")
            and os.getenv("DORIS_DATABASE", "").endswith("_test")
            and os.getenv("PAIMON_WAREHOUSE", "").rstrip("/").endswith("/test"))


def paimon(ref, fields, key, changelog, extra_options=None):
    opts = {"bucket": "2", "changelog-producer": changelog, "snapshot.time-retained": "7 d"}
    if fast_trade(ref):
        opts["continuous.discovery-interval"] = "1 s"
    if extra_options:
        opts.update(extra_options)
    return f"CREATE TABLE IF NOT EXISTS {ref} ({key_columns(fields, key)}) WITH ({options(opts)})"


def init(batch, table_options=None):
    statements = catalog() + [f"CREATE DATABASE IF NOT EXISTS {name}" for name in LAYERS]
    for source, spec in TABLES.items():
        if spec["batch"] <= batch:
            statements.append(paimon("ods." + spec["asset"], flink_fields(source), spec["key"], "input", table_options))
    statements.append(paimon("audit.replay_event", REPLAY_COLUMNS, ["event_id"], "input", table_options))
    for ref, model in MODELS.items():
        if model.batch <= batch:
            statements.append(paimon(ref, model.columns, model.key, "lookup", table_options))
    return statements


def streaming(ref=None):
    interval = os.getenv("FLINK_CHECKPOINT_INTERVAL_SECONDS", "30")
    if not re.fullmatch(r"[0-9]{2,3}", interval) or not 15 <= int(interval) <= 120:
        raise ValueError("FLINK_CHECKPOINT_INTERVAL_SECONDS must be an integer from 15 to 120")
    settings = {"execution.runtime-mode": "streaming", "execution.checkpointing.interval": f"{int(interval)} s",
                "execution.checkpointing.min-pause": "10 s", "execution.checkpointing.timeout": "10 min",
                "execution.checkpointing.externalized-checkpoint-retention": "RETAIN_ON_CANCELLATION",
                "state.checkpoints.dir": os.environ["CHECKPOINT_URI"],
                "table.local-time-zone": "UTC", "parallelism.default": "1",
                "restart-strategy.type": "fixed-delay",
                "restart-strategy.fixed-delay.attempts": "3", "restart-strategy.fixed-delay.delay": "5 s"}
    if fast_trade(ref):
        settings["execution.checkpointing.interval"] = "5 s"
        settings["execution.checkpointing.min-pause"] = "2 s"
    return [f"SET {literal(key)} = {literal(value)}" for key, value in settings.items()]


def cdc(source, server_id_base=None, database=None, *, offset=None):
    if source == "replay_event":
        ref, fields, key = "audit.replay_event", REPLAY_COLUMNS, ("event_id",)
    else:
        spec = TABLES[source]
        ref, fields, key = "ods." + spec["asset"], flink_fields(source), spec["key"]
    start_id = int(os.getenv("CDC_SERVER_ID_BASE", "7800")) if server_id_base is None else server_id_base
    server_id = start_id + 16 * list((*TABLES, "replay_event")).index(source)
    opts = {"connector": "mysql-cdc", "hostname": os.environ["CDC_HOST"],
            "port": os.getenv("CDC_PORT", "3306"), "username": os.environ["CDC_USER"],
            "password": os.environ["CDC_PASSWORD"], "database-name": database or os.environ["MYSQL_DATABASE"],
            "table-name": source, "server-id": f"{server_id}-{server_id+15}",
            "server-time-zone": "UTC", "scan.startup.mode": "initial"}
    if os.environ.get("MYSQL_DATABASE", "").endswith("_test"):
        opts.update({"jdbc.properties.sslMode": "REQUIRED", "debezium.database.ssl.mode": "required"})
    if offset:
        opts.update({"scan.startup.mode": "specific-offset", "scan.startup.specific-offset.file": offset["file"],
                     "scan.startup.specific-offset.pos": str(offset["pos"])})
    input_fields = dict(fields)
    if source == "replay_event":
        input_fields["replay_time"] = "TIMESTAMP_LTZ(3)"
    projection = ", ".join("CAST(replay_time AS TIMESTAMP(3))" if field == "replay_time" else f"`{field}`"
                           for field in fields)
    return catalog() + streaming(ref) + [
        f"CREATE TEMPORARY TABLE cdc_input ({key_columns(input_fields, key)}) WITH ({options(opts)})",
        f"INSERT INTO {ref} SELECT {projection} FROM cdc_input",
    ]


def calculate(ref):
    model = MODELS[ref]
    prefix = catalog() + (streaming(ref) if model.streaming else ["SET 'execution.runtime-mode' = 'batch'"])
    if model.streaming:
        prefix.append("SET 'table.exec.sink.upsert-materialize' = 'NONE'")
    if ref == "dim.dim_date":
        dates = (date(2016, 1, 1) + timedelta(days=offset) for offset in range(1096))
        values = ",\n".join(f"(DATE '{d}', {d.year}, {d.month}, {d.day})" for d in dates)
        return prefix + [f"INSERT OVERWRITE {ref} VALUES {values}"]
    action = "INSERT INTO" if model.streaming else "INSERT OVERWRITE"
    return prefix + [f"{action} {ref} {model.select}"]


def doris_init(batch):
    database = identifier(os.environ["DORIS_DATABASE"])
    external = identifier(os.environ["DORIS_EXTERNAL_CATALOG"])
    statements = [
        f"CREATE DATABASE IF NOT EXISTS {database}",
        f"USE {database}",
        f"""CREATE CATALOG IF NOT EXISTS {external} PROPERTIES (
            "type"="paimon","paimon.catalog.type"="hms",
            "hive.metastore.uris"={literal(os.environ["HMS_URI"])},
            "warehouse"={literal(os.environ["PAIMON_WAREHOUSE"])})""",
    ]
    for model in MODELS.values():
        if model.layer != "dws" or model.batch > batch:
            continue
        fields = {field: ("VARCHAR(255)" if kind == "STRING" else
                          "DATETIME(3)" if kind.startswith("TIMESTAMP") else kind)
                  for field, kind in model.columns.items()}
        keys = ", ".join(model.key)
        statements.append(f"""CREATE TABLE IF NOT EXISTS {model.name} ({key_columns(fields, model.key, True)})
            UNIQUE KEY ({keys}) DISTRIBUTED BY HASH ({keys}) BUCKETS 2
            PROPERTIES ("replication_num"="1","enable_unique_key_merge_on_write"="true")""")
    for view, sql in ADS_VIEWS.items():
        stage = "C" if view in {"ads_trade_region", "ads_review_analysis"} else "B" if view in {
            "ads_payment_analysis", "ads_customer_value", "ads_logistics_analysis"} else "A"
        if stage <= batch:
            statements.append(f"CREATE VIEW IF NOT EXISTS {view} AS {sql.strip()}")
    if batch >= "B":
        statements.append("""CREATE TABLE IF NOT EXISTS ads_customer_rfm (
            as_of_date DATE NOT NULL, customer_unique_id VARCHAR(96) NOT NULL,
            recency_days INT, frequency BIGINT, monetary DECIMAL(38,2), segment VARCHAR(32),
            definition_version VARCHAR(32))
            UNIQUE KEY (as_of_date,customer_unique_id) DISTRIBUTED BY HASH (customer_unique_id) BUCKETS 2
            PROPERTIES ("replication_num"="1","enable_unique_key_merge_on_write"="true")""")
    return statements


def sync(ref):
    model = MODELS[ref]
    if model.layer != "dws":
        raise ValueError("Doris physical sync requires DWS input")
    return sync_target(model, ref, os.environ["DORIS_DATABASE"], model.name)


def sync_target(model, source, database, table, label_prefix=None):
    opts = {"connector": "doris", "fenodes": os.environ["DORIS_LOAD_ENDPOINT"],
            "table.identifier": f"{identifier(database)}.{identifier(table)}",
            "username": os.environ["DORIS_LOAD_USER"], "password": os.environ["DORIS_LOAD_PASSWORD"],
            "sink.label-prefix": identifier(label_prefix or os.environ["LAKEHOUSE_CATALOG"]) + "-" + table,
            "sink.enable-2pc": "true", "sink.enable-delete": "true",
            "sink.properties.format": "json", "sink.properties.read_json_by_line": "true"}
    if os.getenv("DORIS_BE_ENDPOINT"):
        opts.update({"benodes": os.environ["DORIS_BE_ENDPOINT"], "auto-redirect": "false"})
    keys = key_columns(model.columns, model.key)
    return catalog() + streaming(source) + [
        f"CREATE TEMPORARY TABLE doris_output ({keys}) WITH ({options(opts)})",
        f"INSERT INTO doris_output SELECT {', '.join(model.columns)} FROM {source}",
    ]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("init", "cdc", "calculate", "doris-init", "sync"))
    parser.add_argument("target")
    args = parser.parse_args()
    operation = {"init": init, "cdc": cdc, "calculate": calculate, "doris-init": doris_init, "sync": sync}
    if args.action in {"init", "doris-init"} and args.target not in ("A", "B", "C"):
        parser.error("target batch must be A, B or C")
    if args.action in ("sync", "cdc"):
        parser.error("CDC and sync may contain credentials. Submit via the control client.")
    print(";\n\n".join(operation[args.action](args.target)) + ";")


if __name__ == "__main__":
    main()
