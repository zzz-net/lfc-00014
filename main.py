import logging
from contextlib import asynccontextmanager
from typing import Optional

from fastapi import FastAPI, HTTPException, Query

from config import AppConfig, get_config
from database import Database
from models import (
    SubmitTaskRequest,
    ManualRedeliveryRequest,
    TaskResponse,
    TaskListResponse,
    AttemptLogResponse,
    ErrorResponse,
    BatchReissueFilterRequest,
    BatchReissuePreviewResponse,
    BatchReissueSubmitRequest,
    BatchReissueOrderResponse,
    BatchReissueSubmitResponse,
    BatchReissueListResponse,
    BatchReissueExportData,
    BatchReissueImportRequest,
    BatchReissueLogResponse,
)
from service import NotificationService
from worker import NotificationWorker

logger = logging.getLogger("main")

_db: Optional[Database] = None
_service: Optional[NotificationService] = None
_worker: Optional[NotificationWorker] = None


def _get_db() -> Database:
    assert _db is not None
    return _db


def _get_service() -> NotificationService:
    assert _service is not None
    return _service


@asynccontextmanager
async def lifespan(app: FastAPI):
    global _db, _service, _worker
    config = get_config()
    _db = Database(config)
    _service = NotificationService(_db, config)
    _worker = NotificationWorker(_db, _service)
    await _worker.start()
    logger.info("Application started with db=%s", config.db_path)
    yield
    if _worker:
        await _worker.stop()
    logger.info("Application shutdown")


app = FastAPI(
    title="Notification Queue Simulator",
    version="1.0.0",
    lifespan=lifespan,
)


@app.post(
    "/tasks",
    response_model=TaskResponse,
    responses={409: {"model": ErrorResponse}},
)
def submit_task(req: SubmitTaskRequest):
    svc = _get_service()
    task, created = svc.submit_task(
        idempotency_key=req.idempotency_key,
        recipient=req.recipient,
        channel=req.channel,
        payload=req.payload,
    )
    if not created:
        raise HTTPException(
            status_code=409,
            detail=f"Active task already exists for idempotency_key '{req.idempotency_key}': {task.id}",
        )
    return task


@app.get("/tasks/{task_id}", response_model=TaskResponse)
def get_task(task_id: str):
    svc = _get_service()
    task = svc.get_task(task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")
    return task


@app.get("/tasks", response_model=TaskListResponse)
def list_tasks(
    state: Optional[str] = Query(None, description="Filter by state"),
    limit: int = Query(50, ge=1, le=500),
    offset: int = Query(0, ge=0),
):
    svc = _get_service()
    tasks, total = svc.list_tasks(state=state, limit=limit, offset=offset)
    return TaskListResponse(tasks=tasks, total=total)


@app.post(
    "/tasks/{task_id}/redelivery",
    response_model=TaskResponse,
    responses={
        400: {"model": ErrorResponse},
        404: {"model": ErrorResponse},
    },
)
def manual_redelivery(task_id: str, req: ManualRedeliveryRequest):
    svc = _get_service()
    try:
        return svc.manual_redelivery(task_id, req.review_note)
    except ValueError as e:
        if "not found" in str(e):
            raise HTTPException(status_code=404, detail=str(e))
        raise HTTPException(status_code=400, detail=str(e))


@app.get("/tasks/{task_id}/attempts", response_model=list[AttemptLogResponse])
def get_attempt_logs(task_id: str):
    task = _get_service().get_task(task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")
    return _get_service().get_attempt_logs(task_id)


@app.post(
    "/tasks/{task_id}/trigger",
    response_model=TaskResponse,
    responses={
        400: {"model": ErrorResponse},
        404: {"model": ErrorResponse},
    },
)
def trigger_task(task_id: str):
    svc = _get_service()
    try:
        return svc.trigger_task(task_id)
    except ValueError as e:
        if "not found" in str(e):
            raise HTTPException(status_code=404, detail=str(e))
        raise HTTPException(status_code=400, detail=str(e))


@app.get("/config")
def get_current_config():
    config = get_config()
    return {
        "max_retries": config.max_retries,
        "base_retry_interval_sec": config.base_retry_interval_sec,
        "retry_backoff_factor": config.retry_backoff_factor,
        "worker_poll_interval_sec": config.worker_poll_interval_sec,
        "sim_success_rate": config.sim_success_rate,
        "sim_temp_fail_rate": config.sim_temp_fail_rate,
        "sim_perm_fail_rate": config.sim_perm_fail_rate,
        "batch_reissue_limit": config.batch_reissue_limit,
        "batch_preview_snapshot_ttl_sec": config.batch_preview_snapshot_ttl_sec,
    }


@app.post(
    "/batch-reissue/preview",
    response_model=BatchReissuePreviewResponse,
    responses={400: {"model": ErrorResponse}},
)
def preview_batch_reissue(req: BatchReissueFilterRequest):
    svc = _get_service()
    try:
        return svc.preview_batch_reissue(
            state=req.state,
            channel=req.channel,
            created_from=req.created_from,
            created_to=req.created_to,
        )
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))


@app.post(
    "/batch-reissue/submit",
    response_model=BatchReissueSubmitResponse,
    responses={400: {"model": ErrorResponse}},
)
def submit_batch_reissue(req: BatchReissueSubmitRequest):
    svc = _get_service()
    try:
        return svc.submit_batch_reissue(
            state=req.state,
            channel=req.channel,
            created_from=req.created_from,
            created_to=req.created_to,
            snapshot_id=req.snapshot_id,
            operator=req.operator,
            operator_note=req.operator_note,
        )
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))


@app.post(
    "/batch-reissue/{order_id}/process",
    response_model=BatchReissueOrderResponse,
    responses={
        400: {"model": ErrorResponse},
        404: {"model": ErrorResponse},
    },
)
def process_batch_reissue(order_id: str):
    svc = _get_service()
    try:
        return svc.process_batch_reissue(order_id)
    except ValueError as e:
        if "not found" in str(e):
            raise HTTPException(status_code=404, detail=str(e))
        raise HTTPException(status_code=400, detail=str(e))


@app.get(
    "/batch-reissue/{order_id}",
    response_model=BatchReissueOrderResponse,
    responses={404: {"model": ErrorResponse}},
)
def get_batch_order(order_id: str):
    svc = _get_service()
    try:
        return svc.get_batch_order(order_id)
    except ValueError as e:
        raise HTTPException(status_code=404, detail=str(e))


@app.get("/batch-reissue", response_model=BatchReissueListResponse)
def list_batch_orders(
    limit: int = Query(50, ge=1, le=500),
    offset: int = Query(0, ge=0),
):
    svc = _get_service()
    orders, total = svc.list_batch_orders(limit=limit, offset=offset)
    return BatchReissueListResponse(orders=orders, total=total)


@app.get(
    "/batch-reissue/{order_id}/export",
    response_model=BatchReissueExportData,
    responses={404: {"model": ErrorResponse}},
)
def export_batch_reissue(order_id: str):
    svc = _get_service()
    try:
        return svc.export_batch_reissue(order_id)
    except ValueError as e:
        raise HTTPException(status_code=404, detail=str(e))


@app.post(
    "/batch-reissue/import",
    response_model=BatchReissueOrderResponse,
    responses={400: {"model": ErrorResponse}},
)
def import_batch_reissue(req: BatchReissueImportRequest):
    svc = _get_service()
    try:
        return svc.import_batch_reissue(
            import_data=req.import_data,
            operator=req.operator,
            operator_note=req.operator_note,
        )
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))


@app.get(
    "/batch-reissue/{order_id}/logs",
    response_model=list[BatchReissueLogResponse],
    responses={404: {"model": ErrorResponse}},
)
def get_batch_logs(order_id: str):
    svc = _get_service()
    try:
        return svc.get_batch_logs(order_id)
    except ValueError as e:
        raise HTTPException(status_code=404, detail=str(e))
