"""Authenticated control and metric query endpoints."""
import os
from contextlib import asynccontextmanager
from dataclasses import asdict
from datetime import date
from decimal import Decimal
from hmac import compare_digest
from typing import Literal
from urllib.error import URLError

from fastapi import Depends, FastAPI, Header, HTTPException, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field
from pymysql import MySQLError

from . import backfill, backfill_publication, boundaries, control, metadata, quality, release, semantic
from .flink import Flink, FlinkError

@asynccontextmanager
async def lifespan(app):
    pool = semantic.QueryConnectionPool(int(os.getenv("DORIS_QUERY_POOL_SIZE", "8")))
    app.state.metric_connections = pool
    try:
        yield
    finally:
        pool.close()


app = FastAPI(title="Olist Lakehouse", docs_url=None, redoc_url=None, lifespan=lifespan)


ROLE_TOKENS = {
    "analyst": "SEMANTIC_API_TOKEN",
    "developer": "DEVELOPER_API_TOKEN",
    "release_operator": "RELEASE_OPERATOR_API_TOKEN",
    "governance_operator": "GOVERNANCE_OPERATOR_API_TOKEN",
    "admin": "CONTROL_API_TOKEN",
}


def authorization(*allowed):
    def check(authorization: str = Header(default="")):
        supplied = authorization.encode()
        roles = [role for role, secret in ROLE_TOKENS.items() if (configured := os.getenv(secret))
                 and compare_digest(supplied, f"Bearer {configured}".encode())]
        if not roles:
            raise HTTPException(401, detail="UNAUTHORIZED")
        if len(roles) != 1:
            raise HTTPException(503, detail="ROLE_CREDENTIALS_NOT_DISTINCT")
        if roles[0] not in allowed:
            raise HTTPException(403, detail="FORBIDDEN")
        return roles[0]
    return check


metric_auth = Depends(authorization("analyst", "admin"))
inspect_auth = Depends(authorization("developer", "release_operator", "governance_operator", "admin"))
validate_auth = Depends(authorization("developer", "release_operator", "admin"))
release_operator = authorization("release_operator", "admin")
release_auth = Depends(release_operator)
governance = authorization("governance_operator", "admin")
governance_auth = Depends(governance)


class DateRange(BaseModel):
    start: date
    end_exclusive: date


class Sort(BaseModel):
    metric: str
    direction: Literal["asc", "desc"]


class MetricQuery(BaseModel):
    metrics: list[str] = Field(min_length=1, max_length=20)
    dimensions: list[str] = Field(default_factory=list, max_length=5)
    time_range: DateRange
    order_by: Sort | None = None
    limit: int = Field(default=100, ge=1, le=1000)
    allow_daily_rollup: bool = Field(default=False, description="Allow Doris daily aggregates with their own materialization lag")


class JobOperation(BaseModel):
    release: str = Field(pattern=r"^[0-9a-f]{40,64}$")


class IncidentResolution(BaseModel):
    run_id: str = Field(pattern=r"^[a-zA-Z0-9_.-]{1,64}$")
    resolution: str = Field(min_length=1, max_length=500)


class BackfillStage(DateRange):
    run_id: str = Field(pattern=r"^[a-zA-Z0-9_.-]{1,64}$")
    snapshot_id: int | None = Field(default=None, ge=1)
    source_snapshots: dict[str, int] | None = None
    target: Literal["dws.dws_trade_amount_1d", "dws.dws_payment_type_1d", "dws.dws_review_order_1d",
                    "dws.dws_logistics_region_1d", "dws.dws_customer_trade_1d", "dws.dws_customer_lifetime",
                    "dws.dws_trade_region_1d"] = backfill.TARGET


class BackfillPublicationRequest(BaseModel):
    approval_id: str = Field(pattern=r"^[a-zA-Z0-9_.-]{1,64}$")


class BackfillApproval(BackfillPublicationRequest):
    scenario: str = Field(pattern=r"^[a-z][a-z0-9_]{0,54}_scenario$")
    manifest_sha: str = Field(pattern=r"^[0-9a-f]{64}$")


def operation_principal(role):
    name = "CONTROL_API_PRINCIPAL" if role == "admin" else f"{role.upper()}_PRINCIPAL"
    return os.getenv(name) or role


@app.get("/api/v1/metrics", dependencies=[metric_auth])
def metric_catalog():
    return {name: asdict(metric) for name, metric in semantic.METRICS.items()}


@app.get("/api/v1/metrics/{metric_id}", dependencies=[metric_auth])
def metric(metric_id: str):
    if metric_id not in semantic.METRICS:
        raise HTTPException(404, detail="UNKNOWN_METRIC")
    return asdict(semantic.METRICS[metric_id])


@app.get("/api/v1/entities", dependencies=[metric_auth])
def entities():
    return semantic.ENTITIES


@app.get("/api/v1/metrics/{metric_id}/lineage", dependencies=[metric_auth])
def metric_lineage(metric_id: str):
    if metric_id not in semantic.METRICS:
        raise HTTPException(404, detail="UNKNOWN_METRIC")
    return metadata.lineage(metric_id)


@app.post("/api/v1/metrics/query", dependencies=[metric_auth])
def metric_query(query: MetricQuery, request: Request):
    order = (query.order_by.metric, query.order_by.direction) if query.order_by else None
    try:
        sql, params, sources = semantic.compile_query(query.metrics, query.dimensions, query.time_range.start,
                                                     query.time_range.end_exclusive, order, query.limit,
                                                     allow_daily_rollup=query.allow_daily_rollup)
    except semantic.MetricError as error:
        raise HTTPException(422, detail=str(error)) from None
    try:
        rows = request.app.state.metric_connections.fetch_metrics(sql, params)
    except (MySQLError, OSError) as error:
        raise HTTPException(503, detail="DATA_NOT_READY") from None
    data = [{key: str(value) if isinstance(value, Decimal) else value for key, value in row.items()} for row in rows]
    return {"data": data, "time_range": query.time_range, "sources": sources,
            "quality_status": "NOT_VERIFIED",
            "metrics": {name: {"unit": semantic.METRICS[name].unit, "version": semantic.METRICS[name].version}
                        for name in query.metrics}}


@app.get("/v1/jobs/{job_key}/status", dependencies=[inspect_auth])
def job_status(job_key: str):
    if job_key not in control.job_catalog():
        raise HTTPException(404, detail="UNKNOWN_JOB")
    with control.connect() as connection:
        return control.status(connection, Flink(), job_key)


@app.post("/v1/releases/validate", dependencies=[validate_auth])
def release_validation(batch: Literal["A", "B", "C"] = "A"):
    return release.validate(batch, compile_sql=True)


@app.post("/v1/boundaries/resolve", dependencies=[governance_auth])
def boundary_resolution(replay_run_id: str, batch: Literal["A", "B", "C"] = "A"):
    return boundaries.resolve(batch, replay_run_id)


@app.post("/v1/jobs/{job_key}/{action}", dependencies=[release_auth])
def job_action(job_key: str, action: Literal["ensure-running", "stop-savepoint", "restore"],
               operation: JobOperation, idempotency_key: str = Header(min_length=1, max_length=128)):
    if job_key not in control.job_catalog():
        raise HTTPException(404, detail="UNKNOWN_JOB")
    with control.connect() as connection:
        if action == "stop-savepoint":
            return control.stop(connection, Flink(), job_key, operation.release)
        return control.ensure(connection, Flink(), job_key, operation.release, idempotency_key, action == "restore")


@app.get("/v1/quality/runs/{run_id}", dependencies=[governance_auth])
def quality_run(run_id: str):
    try:
        return quality.recorded_results(run_id)
    except ValueError as error:
        raise HTTPException(404, detail=str(error)) from None


@app.post("/v1/quality/incidents/{incident_id}/close")
def close_quality_incident(incident_id: int, operation: IncidentResolution, role: str = Depends(governance)):
    principal = os.getenv(
        "GOVERNANCE_OPERATOR_PRINCIPAL" if role == "governance_operator" else "CONTROL_API_PRINCIPAL") or role
    try:
        return quality.close_incident(incident_id, operation.run_id, principal, operation.resolution)
    except ValueError as error:
        raise HTTPException(409, detail=str(error)) from None


@app.post("/v1/backfills", dependencies=[governance_auth])
def stage_backfill(operation: BackfillStage):
    try:
        return backfill.stage(operation.run_id, operation.start, operation.end_exclusive, operation.snapshot_id,
                              operation.target, source_snapshots=operation.source_snapshots)
    except ValueError as error:
        raise HTTPException(409, detail=str(error)) from None


@app.post("/v1/backfills/{run_id}/approve")
def approve_backfill(run_id: str, operation: BackfillApproval, role: str = Depends(governance)):
    try:
        return backfill_publication.approve(operation.approval_id, run_id, operation.scenario,
                                            operation.manifest_sha, operation_principal(role))
    except ValueError as error:
        raise HTTPException(409, detail=str(error)) from None


@app.post("/v1/backfills/{run_id}/publish")
def publish_backfill(run_id: str, operation: BackfillPublicationRequest, role: str = Depends(release_operator)):
    try:
        return backfill_publication.publish(operation.approval_id, run_id, operation_principal(role))
    except ValueError as error:
        raise HTTPException(409, detail=str(error)) from None


@app.get("/v1/backfill-publications/{approval_id}", dependencies=[inspect_auth])
def backfill_publication_status(approval_id: str):
    if not (record := backfill_publication.read(approval_id)):
        raise HTTPException(404, detail="UNKNOWN_BACKFILL_APPROVAL")
    return record


@app.exception_handler(FlinkError)
@app.exception_handler(URLError)
@app.exception_handler(MySQLError)
def unavailable(_, error):
    return JSONResponse(status_code=503, content={"detail": "COMPONENT_UNAVAILABLE"})


@app.exception_handler(RuntimeError)
def conflict(_, error):
    return JSONResponse(status_code=409, content={"detail": str(error)})
