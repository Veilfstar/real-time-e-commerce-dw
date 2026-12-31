"""Approved Olist metric queries. SQL identifiers and expressions are registry-owned."""
import os
from contextlib import contextmanager, suppress
from dataclasses import dataclass
from queue import Empty, LifoQueue
from time import monotonic

from .warehouse import identifier


@dataclass(frozen=True)
class Metric:
    batch: str
    relation: str
    date_field: str
    dimensions: tuple
    aggregate: str
    unit: str
    version: str = "1"


METRICS = {}


def register(batch, relation, dated, dimensions, definitions):
    for key, aggregate, unit in definitions:
        METRICS[key] = Metric(batch, relation, dated, tuple(dimensions.split()), aggregate, unit)


register("A", "dwd.dwd_trade_order", "biz_date", "biz_date customer_state order_status", (
    ("order_count", "COUNT(*)", "orders"),
    ("delivered_order_count", "COUNT(CASE WHEN order_status='delivered' THEN 1 END)", "orders"),
    ("canceled_order_count", "COUNT(CASE WHEN order_status='canceled' THEN 1 END)", "orders"),
))
register("A", "dwd.dwd_trade_order", "biz_date", "biz_date customer_state", (
    ("cancel_rate", "COUNT(CASE WHEN order_status='canceled' THEN 1 END)/NULLIF(COUNT(*),0)", "ratio"),
))
register("A", "dwd.dwd_trade_order_item", "biz_date", "biz_date product_id category_code seller_id", (
    ("item_amount", "SUM(price)", "BRL"),
    ("delivered_item_amount", "SUM(CASE WHEN order_status='delivered' THEN price ELSE 0 END)", "BRL"),
    ("freight_amount", "SUM(freight_value)", "BRL"),
    ("item_line_count", "COUNT(*)", "lines"),
))
register("A", "ads_trade_daily_report", "biz_date", "biz_date", (
    ("delivered_avg_order_amount", "SUM(delivered_item_amount)/NULLIF(SUM(delivered_order_count),0)", "BRL"),
))
register("A", "ads_replay_overview", "replay_minute", "scenario_id replay_minute", (
    ("replay_ingest_count", "SUM(replay_ingest_count)", "records"),
))
register("B", "ads_payment_analysis", "order_date", "order_date payment_type", (
    ("payment_amount", "SUM(payment_amount)", "BRL"),
    ("payment_record_count", "SUM(payment_record_count)", "records"),
))
register("B", "customer_period", "biz_date", "", (
    ("buyer_count", "COUNT(*)", "customers"),
    ("repeat_buyer_rate", "COUNT(CASE WHEN orders>=2 THEN 1 END)/NULLIF(COUNT(*),0)", "ratio"),
    ("customer_avg_spend", "SUM(amount)/NULLIF(COUNT(*),0)", "BRL"),
))
register("B", "ads_logistics_analysis", "biz_date", "biz_date customer_state", (
    ("avg_delivery_duration", "SUM(delivery_seconds)/NULLIF(SUM(duration_samples),0)", "seconds"),
    ("on_time_rate", "SUM(on_time_count)/NULLIF(SUM(on_time_samples),0)", "ratio"),
))
register("C", "ads_review_analysis", "review_date", "review_date", (
    ("avg_review_score", "SUM(score_sum)/NULLIF(SUM(review_count),0)", "score"),
    ("bad_review_rate", "SUM(bad_review_count)/NULLIF(SUM(review_count),0)", "ratio"),
))
register("C", "dwd.dwd_order_review", "review_date", "review_date", (
    ("reviewed_order_count", "COUNT(DISTINCT order_id)", "orders"),
))

ENTITIES = {
    "order": {"asset": "dwd.dwd_trade_order", "key": ["order_id"]},
    "item": {"asset": "dwd.dwd_trade_order_item", "key": ["order_id", "order_item_id"],
             "relationships": [{"entity": "order", "via": ["order_id"], "cardinality": "many_to_one"}]},
    "payment": {"asset": "dwd.dwd_trade_payment", "key": ["order_id", "payment_sequential"],
                "relationships": [{"entity": "order", "via": ["order_id"], "cardinality": "many_to_one"}]},
    "review": {"asset": "dwd.dwd_order_review", "key": ["review_id", "order_id"],
               "relationships": [{"entity": "order", "via": ["order_id"], "cardinality": "many_to_one"}]},
    "customer": {"asset": "dim.dim_customer", "key": ["customer_id"]},
}


class MetricError(ValueError):
    pass


ITEM_DAILY_AGGREGATES = {
    "item_amount": "SUM(item_amount)",
    "delivered_item_amount": "SUM(delivered_item_amount)",
    "freight_amount": "SUM(freight_amount)",
    "item_line_count": "COALESCE(SUM(item_line_count),0)",
}


def compile_query(metrics, dimensions, start, end, order_by=None, limit=100, *, database=None, external_catalog=None,
                  allow_daily_rollup=False):
    if not metrics or len(set(metrics)) != len(metrics) or len(set(dimensions)) != len(dimensions):
        raise MetricError("INVALID_QUERY")
    if start >= end or (end - start).days > 3660 or not 1 <= limit <= 1000:
        raise MetricError("INVALID_TIME_RANGE_OR_LIMIT")
    if any(metric not in METRICS for metric in metrics):
        raise MetricError("UNKNOWN_METRIC")
    definitions = [METRICS[metric] for metric in metrics]
    sources = {definition.relation for definition in definitions}
    if len(sources) != 1:
        raise MetricError("INCOMPATIBLE_GRAIN")
    if any(set(dimensions) - set(definition.dimensions) for definition in definitions):
        raise MetricError("INVALID_DIMENSION")
    source = definitions[0].relation
    aggregates = [definition.aggregate for definition in definitions]
    date_field = definitions[0].date_field
    database = identifier(database or os.environ["DORIS_DATABASE"])
    source_assets = [source]
    where = f" WHERE {date_field}>=%s AND {date_field}<%s"
    if (allow_daily_rollup and source == "dwd.dwd_trade_order_item" and set(dimensions) <= {"biz_date"}
            and set(metrics) <= ITEM_DAILY_AGGREGATES.keys()):
        source_assets = ["dws_trade_amount_1d"]
        source = database + "." + source_assets[0]
        aggregates = [ITEM_DAILY_AGGREGATES[metric] for metric in metrics]
    elif source == "customer_period":
        source = f"""(SELECT customer_unique_id, SUM(delivered_order_count) AS orders,
                      SUM(delivered_item_amount) AS amount
                   FROM {database}.dws_customer_trade_1d {where} GROUP BY customer_unique_id) AS customer_period"""
        source_assets = ["dws_customer_trade_1d"]
        where = ""
    elif "." in source:
        source = identifier(external_catalog or os.environ["DORIS_EXTERNAL_CATALOG"]) + "." + source
    else:
        source = database + "." + source
    ordering = ""
    if order_by:
        metric, direction = order_by
        if metric not in metrics or direction not in ("asc", "desc"):
            raise MetricError("INVALID_SORT")
        ordering = f" ORDER BY {metric} {direction}"
        if dimensions:
            ordering += ", " + ", ".join(dimensions)
    elif dimensions:
        ordering = " ORDER BY " + ", ".join(dimensions)
    select = dimensions + [f"{aggregate} AS {name}" for name, aggregate in zip(metrics, aggregates, strict=True)]
    group = " GROUP BY " + ", ".join(dimensions) if dimensions else ""
    sql = f"SELECT {', '.join(select)} FROM {source}{where}{group}{ordering} LIMIT %s"
    return sql, (start, end, limit), source_assets


def connect():
    import pymysql

    return pymysql.connect(host=os.environ["DORIS_HOST"], port=int(os.getenv("DORIS_PORT", "9030")),
                           user=os.environ["DORIS_QUERY_USER"], password=os.environ["DORIS_QUERY_PASSWORD"],
                           cursorclass=pymysql.cursors.DictCursor,
                           autocommit=True, connect_timeout=5, read_timeout=30, write_timeout=10)


class QueryConnectionPool:
    """Bound the number of connections used by one API worker process."""

    def __init__(self, size, acquire_timeout=2, idle_timeout=30):
        if size < 0:
            raise ValueError("DORIS_QUERY_POOL_SIZE must be nonnegative")
        self.size = size
        self.acquire_timeout = acquire_timeout
        self.idle_timeout = idle_timeout
        self.slots = LifoQueue(maxsize=size)
        for _ in range(size):
            self.slots.put_nowait((None, 0))

    @contextmanager
    def connection(self):
        with self._lease() as (connection, _):
            yield connection

    @staticmethod
    def _discard(connection):
        from pymysql import MySQLError

        if connection is not None and connection.open:
            with suppress(MySQLError, OSError):
                connection.close()

    @contextmanager
    def _lease(self, fresh=False):
        if not self.size:
            with connect() as connection:
                yield connection, False
            return

        try:
            connection, returned_at = self.slots.get(timeout=self.acquire_timeout)
        except Empty:
            raise TimeoutError("Doris query connection pool exhausted") from None

        try:
            if connection is not None and (fresh or not connection.open or monotonic() - returned_at >= self.idle_timeout):
                self._discard(connection)
                connection = None
            reused = connection is not None
            if not reused:
                connection = connect()
            yield connection, reused
        except BaseException:
            failed, connection = connection, None
            self._discard(failed)
            raise
        finally:
            self.slots.put_nowait((connection, monotonic()))

    def fetch_metrics(self, sql, params):
        """Retry a registry-generated SELECT once if an idle server session disappeared."""
        from pymysql.constants import CR
        from pymysql.err import OperationalError

        for fresh in (False, True):
            reused = False
            try:
                with self._lease(fresh) as (connection, reused), connection.cursor() as cursor:
                    cursor.execute(sql, params)
                    return cursor.fetchall()
            except OperationalError as error:
                if (not reused or not error.args or error.args[0] not in (CR.CR_SERVER_GONE_ERROR, CR.CR_SERVER_LOST)
                        or isinstance(error.__context__, TimeoutError)):
                    raise

    def close(self):
        # The ASGI lifespan closes the pool after outstanding requests exit.
        while not self.slots.empty():
            connection, _ = self.slots.get_nowait()
            self._discard(connection)
