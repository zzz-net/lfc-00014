import json
import random
from datetime import datetime, timezone, timedelta
from typing import Optional

from config import AppConfig, get_config
from database import Database
from models import (
    TaskState,
    SimResult,
    TaskResponse,
    AttemptLogResponse,
    BatchPreviewItem,
    BatchReissuePreviewResponse,
    BatchOrderItemResponse,
    BatchReissueOrderResponse,
    BatchReissueSubmitResponse,
    BatchReissueOrderSummary,
    BatchReissueExportData,
    BatchReissueLogResponse,
    BatchOrderStatus,
    BatchItemStatus,
    ExclusionReason,
    DriftedTaskItem,
    PreviewSnapshotData,
    SnapshotStatus,
)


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

    def preview_batch_reissue(
        self,
        state: Optional[str] = None,
        channel: Optional[str] = None,
        created_from: Optional[str] = None,
        created_to: Optional[str] = None,
    ) -> BatchReissuePreviewResponse:
        candidates = self._db.filter_candidates(
            state=state,
            channel=channel,
            created_from=created_from,
            created_to=created_to,
            limit=self._config.batch_reissue_limit,
        )
        items = []
        for task in candidates:
            eligible, reason = self._check_reissue_eligibility(task)
            items.append(
                BatchPreviewItem(
                    task_id=task["id"],
                    idempotency_key=task["idempotency_key"],
                    recipient=task["recipient"],
                    channel=task["channel"],
                    state=task["state"],
                    created_at=task["created_at"],
                    eligible=eligible,
                    exclusion_reason=reason,
                )
            )
        eligible_count = sum(1 for i in items if i.eligible)
        excluded_count = len(items) - eligible_count

        candidate_ids = [t["id"] for t in candidates]
        filter_conditions = {
            "state": state,
            "channel": channel,
            "created_from": created_from,
            "created_to": created_to,
        }
        preview_items_dicts = [i.model_dump(mode="json") for i in items]

        snapshot = self._db.create_preview_snapshot(
            candidate_task_ids=candidate_ids,
            filter_conditions=filter_conditions,
            eligible_count=eligible_count,
            excluded_count=excluded_count,
            preview_items=preview_items_dicts,
            ttl_seconds=self._config.batch_preview_snapshot_ttl_sec,
        )

        return BatchReissuePreviewResponse(
            snapshot_id=snapshot["id"],
            snapshot_expires_at=snapshot["expires_at"],
            eligible_count=eligible_count,
            excluded_count=excluded_count,
            items=items,
        )

    def _check_reissue_eligibility(self, task: dict, exclude_order_id: Optional[str] = None) -> tuple[bool, Optional[ExclusionReason]]:
        if task["state"] == TaskState.DELIVERED.value:
            return False, ExclusionReason.ALREADY_DELIVERED
        if task["state"] == TaskState.RETRYING.value:
            return False, ExclusionReason.CURRENTLY_RETRYING
        active_task = self._db.find_active_task_by_idempotency_key(task["idempotency_key"])
        if active_task and active_task["id"] != task["id"]:
            return False, ExclusionReason.IDEMPOTENCY_KEY_CONFLICT
        occupancy = self._db.find_active_batch_occupancy(task["id"], exclude_order_id=exclude_order_id)
        if occupancy:
            return False, ExclusionReason.ALREADY_IN_BATCH
        return True, None

    def _task_matches_filter(
        self,
        task: dict,
        filter_conditions: dict,
    ) -> bool:
        if filter_conditions.get("state") and task["state"] != filter_conditions["state"]:
            return False
        if filter_conditions.get("channel") and task["channel"] != filter_conditions["channel"]:
            return False
        if filter_conditions.get("created_from") and task["created_at"] < filter_conditions["created_from"]:
            return False
        if filter_conditions.get("created_to") and task["created_at"] > filter_conditions["created_to"]:
            return False
        return True

    def submit_batch_reissue(
        self,
        state: Optional[str],
        channel: Optional[str],
        created_from: Optional[str],
        created_to: Optional[str],
        operator: str,
        operator_note: str,
        snapshot_id: Optional[str] = None,
    ) -> BatchReissueSubmitResponse:
        invalid_tasks: list[DriftedTaskItem] = []
        expired_snapshot = False
        used_snapshot_id = None

        if snapshot_id:
            used_snapshot_id = snapshot_id
            self._db.mark_snapshot_expired_if_needed(snapshot_id)
            snapshot = self._db.get_preview_snapshot(snapshot_id)

            if not snapshot:
                raise ValueError(f"Snapshot not found: {snapshot_id}")

            if snapshot["status"] == SnapshotStatus.CONSUMED.value:
                raise ValueError(f"Snapshot already consumed by order: {snapshot.get('consumed_by_order_id')}")

            if snapshot["status"] == SnapshotStatus.IMPORTED.value:
                raise ValueError(f"Snapshot already imported and bound to order: {snapshot.get('consumed_by_order_id')}")

            if snapshot["status"] == SnapshotStatus.EXPIRED.value:
                expired_snapshot = True
                candidate_ids = snapshot["candidate_task_ids"]
                total_count = len(candidate_ids)
                order = self._db.create_batch_order(
                    operator=operator,
                    operator_note=operator_note,
                    status=BatchOrderStatus.SUBMITTED.value,
                    total_count=total_count,
                    eligible_count=0,
                    excluded_count=total_count,
                )
                order_id = order["id"]
                self._db.insert_batch_log(
                    order_id=order_id,
                    task_id=None,
                    action="snapshot_created",
                    result=f"snapshot_id={snapshot_id},candidate_count={total_count},eligible={snapshot['eligible_count']},excluded={snapshot['excluded_count']},created_at={snapshot['created_at']},expires_at={snapshot['expires_at']}",
                    operator=operator,
                    operator_note=operator_note,
                )
                self._db.insert_batch_log(
                    order_id=order_id,
                    task_id=None,
                    action="snapshot_expired",
                    result=f"snapshot_id={snapshot_id},expires_at={snapshot['expires_at']},checked_at={datetime.now(timezone.utc).isoformat()}",
                    operator=operator,
                    operator_note=operator_note,
                )
                raise ValueError(f"Snapshot expired: {snapshot_id}")

            candidate_ids = snapshot["candidate_task_ids"]
            filter_conditions = snapshot["filter_conditions"]

            eligible_tasks = []
            excluded_tasks = []

            for task_id in candidate_ids:
                task = self._db.get_task(task_id)
                preview_item_map = {p["task_id"]: p for p in snapshot["preview_items"]}
                preview_item = preview_item_map.get(task_id, {})

                if not task:
                    invalid_tasks.append(DriftedTaskItem(
                        task_id=task_id,
                        idempotency_key=preview_item.get("idempotency_key", "unknown"),
                        original_state=preview_item.get("state", "unknown"),
                        current_state=None,
                        drift_reason=ExclusionReason.TASK_NOT_FOUND,
                    ))
                    excluded_tasks.append(({
                        "id": task_id,
                        "idempotency_key": preview_item.get("idempotency_key", "unknown"),
                        "recipient": preview_item.get("recipient", "unknown"),
                        "channel": preview_item.get("channel", "unknown"),
                        "state": "not_found",
                    }, ExclusionReason.TASK_NOT_FOUND))
                    continue

                eligible, reason = self._check_reissue_eligibility(task)
                if not eligible:
                    invalid_tasks.append(DriftedTaskItem(
                        task_id=task_id,
                        idempotency_key=task["idempotency_key"],
                        original_state=preview_item.get("state", task["state"]),
                        current_state=task["state"],
                        drift_reason=reason or ExclusionReason.STATE_DRIFTED,
                    ))
                    excluded_tasks.append((task, reason))
                    continue

                if not self._task_matches_filter(task, filter_conditions):
                    invalid_tasks.append(DriftedTaskItem(
                        task_id=task_id,
                        idempotency_key=task["idempotency_key"],
                        original_state=preview_item.get("state", task["state"]),
                        current_state=task["state"],
                        drift_reason=ExclusionReason.NO_LONGER_MATCHES_FILTER,
                    ))
                    excluded_tasks.append((task, ExclusionReason.NO_LONGER_MATCHES_FILTER))
                    continue

                eligible_tasks.append(task)

            total_count = len(candidate_ids)
            eligible_count = len(eligible_tasks)
            excluded_count = len(excluded_tasks)
            drifted_count = len(invalid_tasks)

            order = self._db.create_batch_order(
                operator=operator,
                operator_note=operator_note,
                status=BatchOrderStatus.SUBMITTED.value,
                total_count=total_count,
                eligible_count=eligible_count,
                excluded_count=excluded_count,
            )
            order_id = order["id"]

            self._db.update_snapshot_status(
                snapshot_id=snapshot_id,
                status=SnapshotStatus.CONSUMED.value,
                consumed_by_order_id=order_id,
            )

            self._db.insert_batch_log(
                order_id=order_id,
                task_id=None,
                action="snapshot_created",
                result=f"snapshot_id={snapshot_id},candidate_count={total_count},eligible={snapshot['eligible_count']},excluded={snapshot['excluded_count']},created_at={snapshot['created_at']},expires_at={snapshot['expires_at']}",
                operator=operator,
                operator_note=operator_note,
            )
            self._db.insert_batch_log(
                order_id=order_id,
                task_id=None,
                action="snapshot_validated",
                result=f"snapshot_id={snapshot_id},eligible={eligible_count},excluded={excluded_count},drifted={drifted_count}",
                operator=operator,
                operator_note=operator_note,
            )

            for dt in invalid_tasks:
                self._db.insert_batch_log(
                    order_id=order_id,
                    task_id=dt.task_id,
                    action="snapshot_conflict",
                    result=f"reason={dt.drift_reason.value},original_state={dt.original_state},current_state={dt.current_state or 'N/A'}",
                    operator=operator,
                    operator_note=None,
                )

        else:
            candidates = self._db.filter_candidates(
                state=state,
                channel=channel,
                created_from=created_from,
                created_to=created_to,
                limit=self._config.batch_reissue_limit,
            )
            eligible_tasks = []
            excluded_tasks = []
            for task in candidates:
                eligible, reason = self._check_reissue_eligibility(task)
                if eligible:
                    eligible_tasks.append(task)
                else:
                    excluded_tasks.append((task, reason))

            total_count = len(candidates)
            eligible_count = len(eligible_tasks)
            excluded_count = len(excluded_tasks)
            drifted_count = 0

            order = self._db.create_batch_order(
                operator=operator,
                operator_note=operator_note,
                status=BatchOrderStatus.SUBMITTED.value,
                total_count=total_count,
                eligible_count=eligible_count,
                excluded_count=excluded_count,
            )
            order_id = order["id"]

        for task in eligible_tasks:
            self._db.insert_batch_item(
                order_id=order_id,
                task_id=task["id"],
                idempotency_key=task["idempotency_key"],
                recipient=task["recipient"],
                channel=task["channel"],
                original_state=task["state"],
                status=BatchItemStatus.PENDING.value,
            )

        for task, reason in excluded_tasks:
            self._db.insert_batch_item(
                order_id=order_id,
                task_id=task["id"],
                idempotency_key=task["idempotency_key"],
                recipient=task["recipient"],
                channel=task["channel"],
                original_state=task["state"],
                status=BatchItemStatus.EXCLUDED.value,
                exclusion_reason=reason.value if reason else None,
            )

        self._db.insert_batch_log(
            order_id=order_id,
            task_id=None,
            action="batch_submitted",
            result=f"eligible={eligible_count},excluded={excluded_count},drifted={drifted_count}",
            operator=operator,
            operator_note=operator_note,
        )

        return self._build_submit_response(
            order_id=order_id,
            invalid_tasks=invalid_tasks,
            drifted_count=drifted_count,
            expired_snapshot=expired_snapshot,
            snapshot_id=used_snapshot_id,
        )

    def process_batch_reissue(self, order_id: str) -> BatchReissueOrderResponse:
        order = self._db.get_batch_order(order_id)
        if not order:
            raise ValueError("Batch order not found")
        if order["status"] not in (
            BatchOrderStatus.SUBMITTED.value,
            BatchOrderStatus.PROCESSING.value,
            BatchOrderStatus.IMPORTED.value,
        ):
            raise ValueError(f"Batch order status '{order['status']}' cannot be processed")

        self._db.update_batch_order_status(order_id, BatchOrderStatus.PROCESSING.value)

        items = self._db.get_batch_items(order_id)
        pending_items = [i for i in items if i["status"] == BatchItemStatus.PENDING.value]

        for item in pending_items:
            task = self._db.get_task(item["task_id"])
            if not task:
                self._db.update_batch_item_status(
                    item["id"],
                    BatchItemStatus.SKIPPED.value,
                    processing_result="task_not_found",
                )
                self._db.insert_batch_log(
                    order_id=order_id,
                    task_id=item["task_id"],
                    action="process_task",
                    result="skipped:task_not_found",
                    operator=order["operator"],
                    operator_note=None,
                )
                continue

            eligible, reason = self._check_reissue_eligibility(task, exclude_order_id=order_id)
            if not eligible:
                self._db.update_batch_item_status(
                    item["id"],
                    BatchItemStatus.SKIPPED.value,
                    processing_result=f"ineligible:{reason.value if reason else 'unknown'}",
                )
                self._db.insert_batch_log(
                    order_id=order_id,
                    task_id=item["task_id"],
                    action="process_task",
                    result=f"skipped:ineligible:{reason.value if reason else 'unknown'}",
                    operator=order["operator"],
                    operator_note=None,
                )
                continue

            if task["state"] == TaskState.DEAD_LETTER.value:
                next_retry = datetime.now(timezone.utc).isoformat()
                self._db.update_task_state(
                    task_id=task["id"],
                    new_state=TaskState.MANUAL_REDELIVERY.value,
                    attempt_count=0,
                    next_retry_at=next_retry,
                    review_note=f"batch_reissue:{order_id}",
                )
                result = self.process_task(task["id"])
                if result.state == TaskState.DELIVERED:
                    self._db.update_batch_item_status(
                        item["id"],
                        BatchItemStatus.SUCCESS.value,
                        processing_result="delivered",
                    )
                    self._db.insert_batch_log(
                        order_id=order_id,
                        task_id=item["task_id"],
                        action="process_task",
                        result="delivered",
                        operator=order["operator"],
                        operator_note=None,
                    )
                else:
                    self._db.update_batch_item_status(
                        item["id"],
                        BatchItemStatus.FAILED.value,
                        processing_result=f"state={result.state.value}",
                    )
                    self._db.insert_batch_log(
                        order_id=order_id,
                        task_id=item["task_id"],
                        action="process_task",
                        result=f"failed:state={result.state.value}",
                        operator=order["operator"],
                        operator_note=None,
                    )
            else:
                self._db.update_batch_item_status(
                    item["id"],
                    BatchItemStatus.SKIPPED.value,
                    processing_result=f"not_dead_letter:state={task['state']}",
                )
                self._db.insert_batch_log(
                    order_id=order_id,
                    task_id=item["task_id"],
                    action="process_task",
                    result=f"skipped:not_dead_letter:state={task['state']}",
                    operator=order["operator"],
                    operator_note=None,
                )

        self._db.update_batch_order_status(order_id, BatchOrderStatus.COMPLETED.value)
        self._db.insert_batch_log(
            order_id=order_id,
            task_id=None,
            action="batch_completed",
            result=None,
            operator=order["operator"],
            operator_note=None,
        )

        return self._build_order_response(order_id)

    def get_batch_order(self, order_id: str) -> BatchReissueOrderResponse:
        order = self._db.get_batch_order(order_id)
        if not order:
            raise ValueError("Batch order not found")
        return self._build_order_response(order_id)

    def list_batch_orders(self, limit: int = 50, offset: int = 0) -> tuple[list[BatchReissueOrderSummary], int]:
        orders, total = self._db.list_batch_orders(limit=limit, offset=offset)
        summaries = [
            BatchReissueOrderSummary(
                id=o["id"],
                operator=o["operator"],
                operator_note=o["operator_note"],
                status=BatchOrderStatus(o["status"]),
                total_count=o["total_count"],
                eligible_count=o["eligible_count"],
                excluded_count=o["excluded_count"],
                created_at=o["created_at"],
                updated_at=o["updated_at"],
            )
            for o in orders
        ]
        return summaries, total

    def export_batch_reissue(self, order_id: str) -> BatchReissueExportData:
        order_resp = self.get_batch_order(order_id)

        items = self._db.get_batch_items(order_id)
        snapshot = self._db.get_snapshot_by_order_id(order_id)
        snapshot_id = None
        snapshot_data = None
        if snapshot:
            snapshot_id = snapshot["id"]
            snapshot_data = PreviewSnapshotData(
                candidate_task_ids=snapshot["candidate_task_ids"],
                filter_conditions=snapshot["filter_conditions"],
                eligible_count=snapshot["eligible_count"],
                excluded_count=snapshot["excluded_count"],
                preview_items=snapshot["preview_items"],
            )
            version = "1.1"
        else:
            version = "1.0"

        if not snapshot_data:
            candidate_ids = [i["task_id"] for i in items]
            eligible_count = sum(1 for i in items if i["status"] == BatchItemStatus.PENDING.value)
            excluded_count = sum(1 for i in items if i["status"] == BatchItemStatus.EXCLUDED.value)
            preview_items = [
                {
                    "task_id": i["task_id"],
                    "idempotency_key": i["idempotency_key"],
                    "recipient": i["recipient"],
                    "channel": i["channel"],
                    "state": i["original_state"],
                    "created_at": "",
                    "eligible": i["status"] != BatchItemStatus.EXCLUDED.value,
                    "exclusion_reason": i.get("exclusion_reason"),
                }
                for i in items
            ]
            snapshot_data = PreviewSnapshotData(
                candidate_task_ids=candidate_ids,
                filter_conditions={},
                eligible_count=eligible_count,
                excluded_count=excluded_count,
                preview_items=preview_items,
            )

        return BatchReissueExportData(
            version=version,
            exported_at=datetime.now(timezone.utc).isoformat(),
            order=order_resp,
            snapshot_id=snapshot_id,
            snapshot=snapshot_data if snapshot_id else None,
        )

    def import_batch_reissue(
        self,
        import_data: str,
        operator: str,
        operator_note: str,
    ) -> BatchReissueOrderResponse:
        data = json.loads(import_data)
        if "order" not in data:
            raise ValueError("Invalid import data: missing 'order' field")

        imported_order = data["order"]
        imported_items = imported_order.get("items", [])
        imported_snapshot = data.get("snapshot")
        imported_snapshot_id = data.get("snapshot_id")
        original_order_id = imported_order.get("id")

        eligible_items = []
        excluded_items = []
        _pending_statuses = {BatchItemStatus.PENDING.value, BatchItemStatus.ELIGIBLE.value}
        for item_data in imported_items:
            if item_data.get("status") == BatchItemStatus.EXCLUDED.value:
                excluded_items.append(item_data)
                continue
            if item_data.get("status") == BatchItemStatus.SUCCESS.value:
                continue
            if item_data.get("status") == BatchItemStatus.SKIPPED.value:
                continue
            if item_data.get("status") in _pending_statuses:
                eligible_items.append(item_data)

        eligible_count = len(eligible_items)
        excluded_count = len(excluded_items)
        total_count = eligible_count + excluded_count

        order = self._db.create_batch_order(
            operator=operator,
            operator_note=operator_note,
            status=BatchOrderStatus.IMPORTED.value,
            total_count=total_count,
            eligible_count=eligible_count,
            excluded_count=excluded_count,
        )
        new_order_id = order["id"]

        if imported_snapshot:
            filter_conditions = imported_snapshot.get("filter_conditions", {})
            candidate_ids = imported_snapshot.get("candidate_task_ids", [])
            snapshot_preview_items = imported_snapshot.get("preview_items", [])
            new_snapshot = self._db.create_preview_snapshot(
                candidate_task_ids=candidate_ids,
                filter_conditions=filter_conditions,
                eligible_count=imported_snapshot.get("eligible_count", eligible_count),
                excluded_count=imported_snapshot.get("excluded_count", excluded_count),
                preview_items=snapshot_preview_items,
                ttl_seconds=self._config.batch_preview_snapshot_ttl_sec,
            )
            self._db.update_snapshot_status(
                snapshot_id=new_snapshot["id"],
                status=SnapshotStatus.IMPORTED.value,
                consumed_by_order_id=new_order_id,
            )
            self._db.insert_batch_log(
                order_id=new_order_id,
                task_id=None,
                action="snapshot_imported",
                result=f"imported_snapshot_id={imported_snapshot_id or 'N/A'},new_snapshot_id={new_snapshot['id']}",
                operator=operator,
                operator_note=operator_note,
            )

        for item_data in eligible_items:
            task = self._db.get_task(item_data["task_id"])
            if not task:
                self._db.insert_batch_item(
                    order_id=new_order_id,
                    task_id=item_data["task_id"],
                    idempotency_key=item_data["idempotency_key"],
                    recipient=item_data["recipient"],
                    channel=item_data["channel"],
                    original_state=item_data.get("original_state", "unknown"),
                    status=BatchItemStatus.EXCLUDED.value,
                    exclusion_reason=ExclusionReason.TASK_NOT_FOUND.value,
                )
                excluded_count += 1
                eligible_count -= 1
                continue

            eligible, reason = self._check_reissue_eligibility(task, exclude_order_id=original_order_id)
            if eligible:
                self._db.insert_batch_item(
                    order_id=new_order_id,
                    task_id=item_data["task_id"],
                    idempotency_key=task["idempotency_key"],
                    recipient=task["recipient"],
                    channel=task["channel"],
                    original_state=task["state"],
                    status=BatchItemStatus.PENDING.value,
                )
            else:
                self._db.insert_batch_item(
                    order_id=new_order_id,
                    task_id=item_data["task_id"],
                    idempotency_key=task["idempotency_key"],
                    recipient=task["recipient"],
                    channel=task["channel"],
                    original_state=task["state"],
                    status=BatchItemStatus.EXCLUDED.value,
                    exclusion_reason=reason.value if reason else None,
                )
                excluded_count += 1
                eligible_count -= 1

        for item_data in excluded_items:
            self._db.insert_batch_item(
                order_id=new_order_id,
                task_id=item_data["task_id"],
                idempotency_key=item_data["idempotency_key"],
                recipient=item_data["recipient"],
                channel=item_data["channel"],
                original_state=item_data.get("original_state", "unknown"),
                status=BatchItemStatus.EXCLUDED.value,
                exclusion_reason=item_data.get("exclusion_reason"),
            )

        self._db.insert_batch_log(
            order_id=new_order_id,
            task_id=None,
            action="batch_imported",
            result=f"eligible={eligible_count},excluded={excluded_count}",
            operator=operator,
            operator_note=operator_note,
        )

        actual_total = eligible_count + excluded_count
        if actual_total != total_count or eligible_count != order["eligible_count"]:
            self._db._get_conn().execute(
                "UPDATE batch_reissue_orders SET total_count = ?, eligible_count = ?, excluded_count = ?, updated_at = ? WHERE id = ?",
                (
                    actual_total,
                    eligible_count,
                    excluded_count,
                    datetime.now(timezone.utc).isoformat(),
                    new_order_id,
                ),
            )
            self._db._get_conn().commit()

        if original_order_id:
            original_order = self._db.get_batch_order(original_order_id)
            if original_order and original_order["status"] == BatchOrderStatus.SUBMITTED.value:
                self._db.update_batch_order_status(
                    original_order_id, BatchOrderStatus.COMPLETED.value
                )

        return self._build_order_response(new_order_id)

    def get_batch_logs(self, order_id: str) -> list[BatchReissueLogResponse]:
        self._db.get_batch_order(order_id)
        logs = self._db.get_batch_logs(order_id)
        return [
            BatchReissueLogResponse(
                id=l["id"],
                order_id=l["order_id"],
                task_id=l["task_id"],
                action=l["action"],
                result=l["result"],
                operator=l["operator"],
                operator_note=l["operator_note"],
                created_at=l["created_at"],
            )
            for l in logs
        ]

    def _build_order_response(self, order_id: str) -> BatchReissueOrderResponse:
        order = self._db.get_batch_order(order_id)
        items = self._db.get_batch_items(order_id)
        item_responses = [
            BatchOrderItemResponse(
                task_id=i["task_id"],
                idempotency_key=i["idempotency_key"],
                recipient=i["recipient"],
                channel=i["channel"],
                original_state=i["original_state"],
                status=BatchItemStatus(i["status"]),
                exclusion_reason=ExclusionReason(i["exclusion_reason"]) if i.get("exclusion_reason") else None,
                processing_result=i.get("processing_result"),
            )
            for i in items
        ]
        snapshot_id = None
        snapshot = self._db.get_snapshot_by_order_id(order_id)
        if snapshot:
            snapshot_id = snapshot["id"]
        return BatchReissueOrderResponse(
            id=order["id"],
            operator=order["operator"],
            operator_note=order["operator_note"],
            status=BatchOrderStatus(order["status"]),
            total_count=order["total_count"],
            eligible_count=order["eligible_count"],
            excluded_count=order["excluded_count"],
            created_at=order["created_at"],
            updated_at=order["updated_at"],
            items=item_responses,
            snapshot_id=snapshot_id,
        )

    def _build_submit_response(
        self,
        order_id: str,
        invalid_tasks: list[DriftedTaskItem],
        drifted_count: int,
        expired_snapshot: bool,
        snapshot_id: Optional[str],
    ) -> BatchReissueSubmitResponse:
        order_resp = self._build_order_response(order_id)
        return BatchReissueSubmitResponse(
            id=order_resp.id,
            operator=order_resp.operator,
            operator_note=order_resp.operator_note,
            status=order_resp.status,
            total_count=order_resp.total_count,
            eligible_count=order_resp.eligible_count,
            excluded_count=order_resp.excluded_count,
            drifted_count=drifted_count,
            expired_snapshot=expired_snapshot,
            invalid_tasks=invalid_tasks,
            created_at=order_resp.created_at,
            updated_at=order_resp.updated_at,
            items=order_resp.items,
            snapshot_id=snapshot_id,
        )
