from enum import Enum
from datetime import datetime
from pydantic import BaseModel, Field
from typing import Optional, Any


class TaskState(str, Enum):
    PENDING = "pending"
    RETRYING = "retrying"
    DELIVERED = "delivered"
    DEAD_LETTER = "dead_letter"
    MANUAL_REDELIVERY = "manual_redelivery"


class SimResult(str, Enum):
    SUCCESS = "success"
    TEMP_FAIL = "temp_fail"
    PERM_FAIL = "perm_fail"


class SnapshotStatus(str, Enum):
    ACTIVE = "active"
    EXPIRED = "expired"
    CONSUMED = "consumed"
    IMPORTED = "imported"


class BatchOrderStatus(str, Enum):
    PREVIEW = "preview"
    SUBMITTED = "submitted"
    PROCESSING = "processing"
    COMPLETED = "completed"
    IMPORTED = "imported"


class BatchItemStatus(str, Enum):
    ELIGIBLE = "eligible"
    EXCLUDED = "excluded"
    PENDING = "pending"
    SUCCESS = "success"
    FAILED = "failed"
    SKIPPED = "skipped"
    DRIFTED = "drifted"


class ExclusionReason(str, Enum):
    ALREADY_DELIVERED = "already_delivered"
    CURRENTLY_RETRYING = "currently_retrying"
    IDEMPOTENCY_KEY_CONFLICT = "idempotency_key_conflict"
    SNAPSHOT_EXPIRED = "snapshot_expired"
    STATE_DRIFTED = "state_drifted"
    NO_LONGER_MATCHES_FILTER = "no_longer_matches_filter"
    TASK_NOT_FOUND = "task_not_found"
    ALREADY_IN_BATCH = "already_in_batch"


class SubmitTaskRequest(BaseModel):
    idempotency_key: str = Field(..., min_length=1)
    recipient: str = Field(..., min_length=1)
    channel: str = Field(default="sms")
    payload: dict = Field(default_factory=dict)


class ManualRedeliveryRequest(BaseModel):
    review_note: str = Field(..., min_length=1)


class BatchReissueFilterRequest(BaseModel):
    state: Optional[str] = None
    channel: Optional[str] = None
    created_from: Optional[str] = None
    created_to: Optional[str] = None


class BatchReissueSubmitRequest(BaseModel):
    state: Optional[str] = None
    channel: Optional[str] = None
    created_from: Optional[str] = None
    created_to: Optional[str] = None
    snapshot_id: Optional[str] = None
    operator: str = Field(..., min_length=1)
    operator_note: str = Field(..., min_length=1)


class BatchReissueImportRequest(BaseModel):
    import_data: str = Field(..., min_length=1)
    operator: str = Field(..., min_length=1)
    operator_note: str = Field(..., min_length=1)


class BatchPreviewItem(BaseModel):
    task_id: str
    idempotency_key: str
    recipient: str
    channel: str
    state: str
    created_at: str
    eligible: bool
    exclusion_reason: Optional[ExclusionReason] = None


class DriftedTaskItem(BaseModel):
    task_id: str
    idempotency_key: str
    original_state: str
    current_state: Optional[str] = None
    drift_reason: ExclusionReason


class BatchReissuePreviewResponse(BaseModel):
    snapshot_id: Optional[str] = None
    snapshot_expires_at: Optional[str] = None
    eligible_count: int
    excluded_count: int
    items: list[BatchPreviewItem]


class BatchOrderItemResponse(BaseModel):
    task_id: str
    idempotency_key: str
    recipient: str
    channel: str
    original_state: str
    status: BatchItemStatus
    exclusion_reason: Optional[ExclusionReason] = None
    processing_result: Optional[str] = None


class BatchReissueOrderResponse(BaseModel):
    id: str
    operator: str
    operator_note: str
    status: BatchOrderStatus
    total_count: int
    eligible_count: int
    excluded_count: int
    created_at: str
    updated_at: str
    items: list[BatchOrderItemResponse]
    snapshot_id: Optional[str] = None


class BatchReissueSubmitResponse(BaseModel):
    id: str
    operator: str
    operator_note: str
    status: BatchOrderStatus
    total_count: int
    eligible_count: int
    excluded_count: int
    drifted_count: int = 0
    expired_snapshot: bool = False
    invalid_tasks: list[DriftedTaskItem] = Field(default_factory=list)
    created_at: str
    updated_at: str
    items: list[BatchOrderItemResponse]
    snapshot_id: Optional[str] = None


class BatchReissueOrderSummary(BaseModel):
    id: str
    operator: str
    operator_note: str
    status: BatchOrderStatus
    total_count: int
    eligible_count: int
    excluded_count: int
    created_at: str
    updated_at: str


class BatchReissueListResponse(BaseModel):
    orders: list[BatchReissueOrderSummary]
    total: int


class PreviewSnapshotData(BaseModel):
    candidate_task_ids: list[str]
    filter_conditions: dict
    eligible_count: int
    excluded_count: int
    preview_items: list[dict]


class BatchReissueExportData(BaseModel):
    version: str = "1.1"
    exported_at: str
    order: BatchReissueOrderResponse
    snapshot_id: Optional[str] = None
    snapshot: Optional[PreviewSnapshotData] = None


class BatchReissueLogResponse(BaseModel):
    id: int
    order_id: str
    task_id: Optional[str] = None
    action: str
    result: Optional[str] = None
    operator: str
    operator_note: Optional[str] = None
    created_at: str


class AttemptLogResponse(BaseModel):
    id: int
    task_id: str
    attempt_number: int
    sim_result: str
    error_message: Optional[str] = None
    created_at: str


class TaskResponse(BaseModel):
    id: str
    idempotency_key: str
    recipient: str
    channel: str
    payload: dict
    state: TaskState
    attempt_count: int
    max_retries: int
    next_retry_at: Optional[str] = None
    review_note: Optional[str] = None
    created_at: str
    updated_at: str


class TaskListResponse(BaseModel):
    tasks: list[TaskResponse]
    total: int


class ErrorResponse(BaseModel):
    detail: str
