"""Benchmark Doris connection reuse and daily rollups through the local metric API."""
import argparse
import hashlib
import json
import os
import secrets
import socket
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from statistics import median
from threading import Lock, Thread
from unittest.mock import patch
from urllib.request import Request, urlopen

import uvicorn

from . import semantic
from .api import MetricQuery, app
from .replay_latency import percentile


def trial(pool_size, concurrency, count, payload, token):
    opened = 0
    lock = Lock()
    open_connection = semantic.connect

    def counted_connect():
        nonlocal opened
        connection = open_connection()
        with lock:
            opened += 1
        return connection

    config = uvicorn.Config(app, log_level="error", access_log=False, lifespan="on")
    server = uvicorn.Server(config)
    with socket.socket() as listener, patch.object(semantic, "connect", counted_connect), patch.dict(
            os.environ, {"DORIS_QUERY_POOL_SIZE": str(pool_size), "SEMANTIC_API_TOKEN": token}):
        listener.bind(("127.0.0.1", 0))
        url = f"http://127.0.0.1:{listener.getsockname()[1]}/api/v1/metrics/query"
        thread = Thread(target=server.run, kwargs={"sockets": [listener]}, daemon=True)
        thread.start()
        try:
            deadline = time.monotonic() + 15
            while not server.started and thread.is_alive() and time.monotonic() < deadline:
                time.sleep(0.05)
            if not server.started:
                raise RuntimeError("Metric API did not start")

            def query(_):
                req = Request(url, data=payload, headers={"Authorization": f"Bearer {token}",
                                                         "Content-Type": "application/json"})
                start = time.perf_counter()
                with urlopen(req, timeout=45) as response:
                    body = response.read()
                return (time.perf_counter() - start) * 1000, body

            _, expected = query(None)
            if not json.loads(expected)["data"]:
                raise RuntimeError("Benchmark requires nonempty metric results")
            opened_after_warmup = opened
            with ThreadPoolExecutor(max_workers=concurrency) as pool:
                samples = list(pool.map(query, range(count)))
            if any(body != expected for _, body in samples):
                raise RuntimeError("Metric responses differed during the benchmark")
            elapsed = [ms for ms, _ in samples]
            response = json.loads(expected)
            sources = response.pop("sources")
            content = json.dumps(response, sort_keys=True).encode()
            return {"pool_size": pool_size, "concurrency": concurrency, "requests": count,
                    "connections_opened": opened - opened_after_warmup,
                    "response_sha256": hashlib.sha256(expected).hexdigest(),
                    "result_sha256": hashlib.sha256(content).hexdigest(), "sources": sources,
                    "p50_ms": round(median(elapsed), 3), "p95_ms": round(percentile(elapsed, 0.95), 3)}
        finally:
            server.should_exit = True
            thread.join(timeout=15)
            if thread.is_alive():
                raise RuntimeError("Metric API did not shut down")


def rollup_comparison(token):
    query = {"metrics": list(semantic.ITEM_DAILY_AGGREGATES), "dimensions": ["biz_date"],
             "time_range": {"start": "2016-01-01", "end_exclusive": "2019-01-01"}, "limit": 1000}
    cases = {"by_day": query, "period": {**query, "dimensions": []},
             "empty_period": {**query, "dimensions": [],
                              "time_range": {"start": "2020-01-01", "end_exclusive": "2020-02-01"}},
             "top_days": {**query, "limit": 20, "order_by": {"metric": "item_amount", "direction": "desc"}}}
    checks = {}
    plans = {}
    with semantic.connect() as connection, connection.cursor() as cursor:
        for name, payload in cases.items():
            parsed = MetricQuery.model_validate(payload)
            order = (parsed.order_by.metric, parsed.order_by.direction) if parsed.order_by else None
            results = []
            for rollup in (False, True):
                sql, params, sources = semantic.compile_query(
                    parsed.metrics, parsed.dimensions, parsed.time_range.start, parsed.time_range.end_exclusive, order,
                    parsed.limit, allow_daily_rollup=rollup)
                if name == "by_day":
                    cursor.execute("EXPLAIN " + sql, params)
                    plans[sources[0]] = cursor.fetchall()
                cursor.execute(sql, params)
                results.append(cursor.fetchall())
            if results[0] != results[1] or not results[0]:
                raise RuntimeError(f"Doris rollup differs from item facts in {name}")
            checks[name] = {"rows": len(results[0]), "matched": True}
    trials = []
    for options in ((False, True), (True, False), (False, True)):
        for rollup in options:
            payload = json.dumps({**query, "allow_daily_rollup": rollup}).encode()
            result = trial(8, 4, 24, payload, token)
            result["allow_daily_rollup"] = rollup
            trials.append(result)
    if len({trial_result["result_sha256"] for trial_result in trials}) != 1:
        raise RuntimeError("HTTP metric responses differed between detail and rollup")
    return {"query": query, "checks": checks, "plans": plans, "trials": trials}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--daily-rollup", action="store_true", help="Compare daily aggregation and item facts")
    args = parser.parse_args()
    if args.output.exists():
        parser.error("Use a new output file")
    token = secrets.token_urlsafe(32)
    if args.daily_rollup:
        report = rollup_comparison(token)
        with args.output.open("x", encoding="utf-8") as stream:
            json.dump(report, stream, indent=2)
            stream.write("\n")
        return
    payload = {"metrics": ["delivered_avg_order_amount"], "dimensions": ["biz_date"],
               "time_range": {"start": "2018-07-01", "end_exclusive": "2018-08-01"}}
    results = []
    for concurrency in (1, 8):
        for sizes in ((0, 8), (8, 0), (0, 8)):
            for size in sizes:
                results.append(trial(size, concurrency, 48, json.dumps(payload).encode(), token))
    if len({row["response_sha256"] for row in results}) != 1:
        raise RuntimeError("The comparison did not return identical metric results")
    with args.output.open("x", encoding="utf-8") as stream:
        json.dump({"query": payload, "trials": results}, stream, indent=2)
        stream.write("\n")


if __name__ == "__main__":
    main()
