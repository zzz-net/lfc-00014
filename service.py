import json
import random
from datetime import datetime, timezone, timedelta
from typing import Optional

from config import AppConfig, get_config
from database import Database
from models import TaskState, SimResult, TaskResponse, AttemptLogResponse


class NotificationService:
    def __init__(self, db: Database, config: Optional[AppConfig] = None):
        self._db = db
        self._config = config or get_config()

    def submit_task(
        self,
        idempotency_key: str,
        recipient: str,
        channel: str,
        payload: dict,
    ) -> tuple[TaskResponse, bool]:
        task, created = self._db.create_task(
            idempotency_key=idempotency_key,
            recipient=recipient,
            channel=channel,
            payload=json.dumps(payload, ensure_ascii=False),
            max_retries=self._config.max_retries,
        )
        return self._task_to_response(task), created

    def get_task(self, task_id: str) -> Optional[TaskResponse]:
        task = self._db.get_task(task_id)
        if not task:
            return None
        return self._task_to_response(task)

    def list_tasks(
        self, state: Optional[str] = None, limit: int = 50, offset: int = 0
    ) -> tuple[list[TaskResponse], int]:
        tasks, total = self._db.list_tasks(state=state, limit=limit, offset=offset)
        return [self._task_to_response(t) for t in tasks], total

    def manual_redelivery(self, task_id: str, review_note: str) -> TaskResponse:
        task = self._db.get_task(task_id)
        if not task:
            raise ValueError("Task not found")
        if task["state"] != TaskState.DEAD_LETTER:
            raise ValueError("Only dead_letter tasks can be manually redelivered")
        if not review_note or not review_note.strip():
            raise ValueError("Review note is required for manual redelivery")
        next_retry = datetime.now(timezone.utc).isoformat()
        self._db.update_task_state(
            task_id=task_id,
            new_state=TaskState.MANUAL_REDELIVERY,
            attempt_count=0,
            next_retry_at=next_retry,
            review_note=review_note.strip(),
        )
        updated = self._db.get_task(task_id)
        return self._task_to_response(updated)

    def get_attempt_logs(self, task_id: str) -> list[AttemptLogResponse]:
        logs = self._db.get_attempt_logs(task_id)
        return [
            AttemptLogResponse(
                id=l["id"],
                task_id=l["task_id"],
                attempt_number=l["attempt_number"],
                sim_result=l["sim_result"],
                error_message=l["error_message"],
                created_at=l["created_at"],
            )
            for l in logs
        ]

    def simulate_send(self) -> tuple[SimResult, Optional[str]]:
        r = random.random()
        s = self._config.sim_success_rate
        t = self._config.sim_temp_fail_rate
        if r < s:
            return SimResult.SUCCESS, None
        elif r < s + t:
            return SimResult.TEMP_FAIL, "Temporary failure: simulated timeout"
        else:
            return SimResult.PERM_FAIL, "Permanent failure: simulated invalid recipient"

    def trigger_task(self, task_id: str) -> TaskResponse:
        task = self._db.get_task(task_id)
        if not task:
            raise ValueError("Task not found")
        if task["state"] != TaskState.MANUAL_REDELIVERY:
            raise ValueError("Only manual_redelivery tasks can be triggered")
        return self.process_task(task_id)

    def process_task(self, task_id: str) -> TaskResponse:
        task = self._db.get_task(task_id)
        if not task:
            raise ValueError("Task not found")
        current_state = task["state"]
        if current_state not in (
            TaskState.PENDING,
            TaskState.RETRYING,
            TaskState.MANUAL_REDELIVERY,
        ):
            return self._task_to_response(task)

        attempt_number = task["attempt_count"] + 1
        sim_result, error_msg = self.simulate_send()

        self._db.insert_attempt_log(
            task_id=task_id,
            attempt_number=attempt_number,
            sim_result=sim_result.value,
            error_message=error_msg,
        )

        if sim_result == SimResult.SUCCESS:
            self._db.update_task_state(
                task_id=task_id,
                new_state=TaskState.DELIVERED,
                attempt_count=attempt_number,
                next_retry_at=None,
            )
        elif sim_result == SimResult.TEMP_FAIL:
            if attempt_number >= task["max_retries"]:
                self._db.update_task_state(
                    task_id=task_id,
                    new_state=TaskState.DEAD_LETTER,
                    attempt_count=attempt_number,
                    next_retry_at=None,
                )
            else:
                delay = self._calculate_retry_delay(attempt_number)
                next_retry = (
                    datetime.now(timezone.utc) + timedelta(seconds=delay)
                ).isoformat()
                new_state = (
                    TaskState.MANUAL_REDELIVERY
                    if current_state == TaskState.MANUAL_REDELIVERY
                    else TaskState.RETRYING
                )
                self._db.update_task_state(
                    task_id=task_id,
                    new_state=new_state,
                    attempt_count=attempt_number,
                    next_retry_at=next_retry,
                )
        elif sim_result == SimResult.PERM_FAIL:
            self._db.update_task_state(
                task_id=task_id,
                new_state=TaskState.DEAD_LETTER,
                attempt_count=attempt_number,
                next_retry_at=None,
            )

        updated = self._db.get_task(task_id)
        return self._task_to_response(updated)

    def _calculate_retry_delay(self, attempt_number: int) -> float:
        return self._config.base_retry_interval_sec * (
            self._config.retry_backoff_factor ** (attempt_number - 1)
        )

    def _task_to_response(self, task: dict) -> TaskResponse:
        return TaskResponse(
            id=task["id"],
            idempotency_key=task["idempotency_key"],
            recipient=task["recipient"],
            channel=task["channel"],
            payload=json.loads(task["payload"]),
            state=TaskState(task["state"]),
            attempt_count=task["attempt_count"],
            max_retries=task["max_retries"],
            next_retry_at=task.get("next_retry_at"),
            review_note=task.get("review_note"),
            created_at=task["created_at"],
            updated_at=task["updated_at"],
        )
