"""Publish four Olist dashboards using Superset's native datasets and charts."""
import json
import os
from http.cookiejar import CookieJar
from urllib.error import HTTPError
from urllib.parse import quote
from urllib.request import HTTPCookieProcessor, Request, build_opener


DASHBOARDS = {
    "olist-trade": ("Olist 每日交易", {
        "订单与金额": ("SELECT biz_date,order_count,delivered_order_count,canceled_order_count,"
                     "item_amount,delivered_item_amount,freight_amount FROM ads_trade_daily_report",
                     ["biz_date", "order_count", "delivered_order_count", "canceled_order_count",
                      "item_amount", "delivered_item_amount", "freight_amount"]),
    }),
    "olist-products": ("Olist 商品和品类", {
        "商品金额": ("SELECT product_id,SUM(item_amount) AS item_amount,SUM(item_line_count) AS lines "
                   "FROM ads_product_sales_rank GROUP BY product_id ORDER BY item_amount DESC LIMIT 50",
                   ["product_id", "item_amount", "lines"]),
        "品类金额": ("SELECT category_code,SUM(item_amount) AS item_amount,SUM(item_line_count) AS lines "
                   "FROM ads_category_sales_rank GROUP BY category_code ORDER BY item_amount DESC LIMIT 30",
                   ["category_code", "item_amount", "lines"]),
    }),
    "olist-sellers": ("Olist 卖家表现", {
        "卖家金额": ("SELECT seller_id,SUM(delivered_item_amount) AS delivered_item_amount,SUM(item_line_count) AS lines "
                   "FROM ads_seller_performance GROUP BY seller_id ORDER BY delivered_item_amount DESC LIMIT 50",
                   ["seller_id", "delivered_item_amount", "lines"]),
    }),
    "olist-replay": ("Olist 回放运行", {
        "每分钟订单回放": ("SELECT scenario_id,replay_minute,replay_ingest_count FROM ads_replay_overview "
                        "ORDER BY replay_minute DESC", ["scenario_id", "replay_minute", "replay_ingest_count"]),
    }),
}


class Superset:
    def __init__(self):
        self.base = os.environ["SUPERSET_URL"].rstrip("/")
        self.opener = build_opener(HTTPCookieProcessor(CookieJar()))
        self.headers = {"Content-Type": "application/json", "Referer": self.base + "/"}
        result = self.request("security/login", "POST", {
            "username": os.environ["SUPERSET_USER"], "password": os.environ["SUPERSET_PASSWORD"],
            "provider": "db", "refresh": False,
        })
        self.headers["Authorization"] = "Bearer " + result["access_token"]
        self.headers["X-CSRFToken"] = self.request("security/csrf_token/")["result"]

    def request(self, path, method="GET", payload=None):
        request = Request(self.base + "/api/v1/" + path, headers=self.headers, method=method,
                          data=json.dumps(payload).encode() if payload is not None else None)
        with self.opener.open(request, timeout=30) as response:
            return json.loads(response.read())


def layout(title, charts):
    elements = {"DASHBOARD_VERSION_KEY": "v2",
                "ROOT_ID": {"id": "ROOT_ID", "type": "ROOT", "children": ["GRID_ID"]},
                "HEADER_ID": {"id": "HEADER_ID", "type": "HEADER", "meta": {"text": title}},
                "GRID_ID": {"id": "GRID_ID", "type": "GRID", "children": [], "parents": ["ROOT_ID"]}}
    for chart_id, label in charts:
        row, chart = f"ROW-{chart_id}", f"CHART-{chart_id}"
        elements["GRID_ID"]["children"].append(row)
        elements[row] = {"id": row, "type": "ROW", "children": [chart], "parents": ["ROOT_ID", "GRID_ID"]}
        elements[chart] = {"id": chart, "type": "CHART", "children": [], "parents": ["ROOT_ID", "GRID_ID", row],
                           "meta": {"chartId": chart_id, "sliceName": label, "width": 12, "height": 48}}
    return elements


def publish():
    api = Superset()
    database_id = os.getenv("SUPERSET_DORIS_DATABASE_ID")
    if database_id:
        database_id = int(database_id)
    else:
        user = quote(os.environ["DORIS_QUERY_USER"], safe="")
        password = quote(os.environ["DORIS_QUERY_PASSWORD"], safe="")
        host = os.getenv("SUPERSET_DORIS_HOST", "doris")
        port = int(os.getenv("SUPERSET_DORIS_PORT", "9030"))
        schema = quote(os.environ["DORIS_DATABASE"], safe="")
        uri = f"mysql+pymysql://{user}:{password}@{host}:{port}/{schema}"
        existing = api.request("database/?q=(page_size:100)")["result"]
        matching = next((row["id"] for row in existing if row["database_name"] == "Olist Doris"), None)
        database_id = matching or api.request("database/", "POST", {
            "database_name": "Olist Doris", "sqlalchemy_uri": uri, "allow_dml": False,
        })["id"]
    results = {}
    for slug, (title, definitions) in DASHBOARDS.items():
        draft = None
        try:
            existing = api.request("dashboard/" + slug)
        except HTTPError as error:
            if error.code != 404:
                raise
        else:
            if existing["result"].get("published"):
                results[slug] = {"id": existing["result"]["id"], "created": False}
                continue
            draft = existing["result"]["id"]
        if draft is not None:
            dashboard_id = draft
        else:
            dashboard = api.request("dashboard/", "POST", {"slug": slug, "dashboard_title": title, "published": False})
            dashboard_id = dashboard["id"]
        charts = []
        for index, (label, (sql, fields)) in enumerate(definitions.items(), start=1):
            dataset = api.request("dataset/", "POST", {"database": database_id, "sql": sql,
                                                      "table_name": f"{slug.replace('-', '_')}_{index}"})
            chart = api.request("chart/", "POST", {
                "slice_name": label, "datasource_id": dataset["id"], "datasource_type": "table",
                "dashboards": [dashboard_id], "viz_type": "table",
                "params": json.dumps({"datasource": f"{dataset['id']}__table", "viz_type": "table",
                                      "query_mode": "raw", "all_columns": fields, "row_limit": 100,
                                      "time_range": "No filter", "adhoc_filters": []}),
            })
            charts.append((chart["id"], label))
        api.request(f"dashboard/{dashboard_id}", "PUT",
                    {"position_json": json.dumps(layout(title, charts)), "published": True})
        results[slug] = {"id": dashboard_id, "created": True, "charts": len(charts)}
    return results


def verify(refresh_datasets=False):
    api = Superset()
    evidence = {}
    for slug, (_, definitions) in DASHBOARDS.items():
        charts = api.request(f"dashboard/{slug}/charts")["result"]
        if {chart["slice_name"] for chart in charts} != set(definitions):
            raise RuntimeError(f"Unexpected chart set for {slug}")
        samples = []
        for chart in charts:
            name = chart["slice_name"]
            fields = definitions[name][1]
            form = chart["form_data"]
            dataset_id = int(form["datasource"].split("__", 1)[0])
            if refresh_datasets:
                api.request(f"dataset/{dataset_id}/refresh", "PUT")
            response = api.request("chart/data", "POST", {
                "datasource": {"id": dataset_id, "type": "table"}, "force": True,
                "queries": [{"columns": fields, "filters": [], "row_limit": 5}],
                "form_data": form, "result_format": "json", "result_type": "full",
            })["result"][0]
            rows = response.get("data")
            if not rows or not all(set(fields) <= row.keys() for row in rows):
                raise RuntimeError(f"{slug} chart {chart['id']} returned no usable data")
            samples.append({"id": chart["id"], "sample_size": len(rows), "fields": fields, "first_row": rows[0]})
        evidence[slug] = samples
    return evidence


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--verify", action="store_true")
    parser.add_argument("--refresh-datasets", action="store_true")
    args = parser.parse_args()
    print(json.dumps(verify(args.refresh_datasets) if args.verify else publish(), ensure_ascii=False, indent=2))
