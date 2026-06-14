from enum import Enum
from datetime import datetime
from pydantic import BaseModel, Field
from typing import Optional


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


class SubmitTaskRequest(BaseModel):
    idempotency_key: str = Field(..., min_length=1)
    recipient: str = Field(..., min_length=1)
    channel: str = Field(default="sms")
    payload: dict = Field(default_factory=dict)


class ManualRedeliveryRequest(BaseModel):
    review_note: str = Field(..., min_length=1)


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
