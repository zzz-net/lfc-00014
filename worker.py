import asyncio
import logging
from datetime import datetime, timezone

from config import get_config
from database import Database
from service import NotificationService

logger = logging.getLogger("worker")


class NotificationWorker:
    def __init__(self, db: Database, service: NotificationService):
        self._db = db
        self._service = service
        self._config = get_config()
        self._running = False
        self._task: asyncio.Task | None = None

    async def start(self):
        if self._running:
            return
        self._running = True
        self._task = asyncio.create_task(self._loop())
        logger.info("Worker started")

    async def stop(self):
        self._running = False
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        logger.info("Worker stopped")

    async def _loop(self):
        while self._running:
            try:
                now = datetime.now(timezone.utc).isoformat()
                due_tasks = self._db.fetch_due_tasks(now, limit=100)
                for task in due_tasks:
                    try:
                        claimed = self._db.claim_task(task["id"], task.get("next_retry_at"))
                        if not claimed:
                            logger.debug("Task %s already claimed by another worker, skipping", task["id"])
                            continue
                        result = self._service.process_task(task["id"])
                        logger.info(
                            "Processed task %s: state=%s attempt=%d",
                            task["id"],
                            result.state.value,
                            result.attempt_count,
                        )
                    except Exception as e:
                        logger.error("Error processing task %s: %s", task["id"], e)
            except Exception as e:
                logger.error("Worker loop error: %s", e)
            await asyncio.sleep(self._config.worker_poll_interval_sec)
