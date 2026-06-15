import os
import sys
import threading
import sqlite3
from datetime import datetime, timezone, timedelta

os.environ["NQ_SIM_SUCCESS_RATE"] = "1.0"
os.environ["NQ_SIM_TEMP_FAIL_RATE"] = "0.0"
os.environ["NQ_SIM_PERM_FAIL_RATE"] = "0.0"
os.environ["NQ_BASE_RETRY_INTERVAL_SEC"] = "1.0"
os.environ["NQ_RETRY_BACKOFF_FACTOR"] = "2.0"
os.environ["NQ_WORKER_POLL_INTERVAL_SEC"] = "0.3"
os.environ["NQ_MAX_RETRIES"] = "3"
def clean_db(db_path):
    for f in [db_path, db_path + "-wal", db_path + "-shm"]:
        if os.path.exists(f):
            try:
                os.remove(f)
            except:
                pass

def direct_conn(db_path):
    conn = sqlite3.connect(db_path, timeout=10)
    conn.row_factory = sqlite3.Row
    return conn

def test_bug1_concurrent_race():
    print("\n" + "=" * 60)
    print("BUG 1 验证: 双 worker 竞争 - 只能有一个成功处理")
    print("=" * 60)

    db_path = "test_bug1.db"
    clean_db(db_path)
    os.environ["NQ_DB_PATH"] = db_path

    import importlib
    import config
    import database
    import models
    importlib.reload(config)
    importlib.reload(database)
    importlib.reload(models)

    from database import Database
    from service import NotificationService
    from config import get_config

    config = get_config()
    db = Database(config)
    svc = NotificationService(db, config)

    task, created = db.create_task(
        idempotency_key=f"race-{int(datetime.now().timestamp())}",
        recipient="race@test.com",
        channel="sms",
        payload="{}",
        max_retries=3,
    )
    task_id = task["id"]
    print(f"创建任务: {task_id[:16]} state={task['state']}")

    now = datetime.now(timezone.utc).isoformat()
    db.update_task_state(task_id, "pending", next_retry_at=now)

    results = []
    errors = []
    barrier = threading.Barrier(2)

    def worker_fn(wid):
        try:
            barrier.wait(timeout=5)
            due = db.fetch_due_tasks(datetime.now(timezone.utc).isoformat(), limit=10)
            for t in due:
                if t["id"] == task_id:
                    claimed = db.claim_task(t["id"], t.get("next_retry_at"))
                    if not claimed:
                        print(f"  Worker {wid}: claim failed, task taken by another")
                        return
                    print(f"  Worker {wid}: claim succeeded, processing")
                    r = svc.process_task(task_id)
                    results.append((wid, r))
                    return
        except Exception as e:
            errors.append((wid, e))
            import traceback
            traceback.print_exc()

    t1 = threading.Thread(target=worker_fn, args=("W1",))
    t2 = threading.Thread(target=worker_fn, args=("W2",))
    print("启动两个 worker 线程竞争...")
    t1.start()
    t2.start()
    t1.join(timeout=10)
    t2.join(timeout=10)

    conn = direct_conn(db_path)
    row = conn.execute("SELECT * FROM tasks WHERE id = ?", (task_id,)).fetchone()
    logs = conn.execute(
        "SELECT * FROM attempt_logs WHERE task_id = ? ORDER BY attempt_number",
        (task_id,),
    ).fetchall()
    conn.close()

    print(f"\n处理完成数: {len(results)} (期望 1)")
    for wid, r in results:
        print(f"  Worker {wid}: state={r.state.value} attempts={r.attempt_count}")

    print(f"\n最终状态: state={row['state']} attempt_count={row['attempt_count']}")
    print(f"日志条数: {len(logs)}")
    for l in logs:
        print(f"  #{l['attempt_number']}: {l['sim_result']}")

    attempt_numbers = [l["attempt_number"] for l in logs]
    success_count = sum(1 for l in logs if l["sim_result"] == "success")

    print("\n--- 检查点 ---")
    print(f"1. 成功处理 worker 数: {len(results)} (期望 1)")
    print(f"2. success 日志数: {success_count} (期望 1)")
    print(f"3. attempt_number 无重复: {len(attempt_numbers) == len(set(attempt_numbers))}")
    print(f"4. attempt_count 字段: {row['attempt_count']} (期望 1)")
    print(f"5. 最终状态: {row['state']} (期望 delivered)")

    assert len(results) == 1, f"FAIL: 只有一个 worker 应该成功，实际 {len(results)} 个"
    assert success_count == 1, f"FAIL: 只有一条 success 日志，实际 {success_count} 条"
    assert len(attempt_numbers) == len(set(attempt_numbers)), f"FAIL: attempt_number 有重复: {attempt_numbers}"
    assert row["attempt_count"] == 1, f"FAIL: attempt_count 应为 1，实际 {row['attempt_count']}"
    assert row["state"] == "delivered", f"FAIL: 状态应为 delivered，实际 {row['state']}"

    print("OK: BUG 1 修复验证通过 - 无重复处理和重复投递")
    clean_db(db_path)

def test_bug2_dead_letter_clear_next_retry():
    print("\n" + "=" * 60)
    print("BUG 2 验证: dead_letter 时 next_retry_at 必须清空")
    print("=" * 60)

    db_path = "test_bug2.db"
    clean_db(db_path)
    os.environ["NQ_DB_PATH"] = db_path

    import importlib
    import config
    import database
    import models
    importlib.reload(config)
    importlib.reload(database)
    importlib.reload(models)

    from database import Database
    from config import get_config

    config = get_config()
    db = Database(config)

    task, created = db.create_task(
        idempotency_key=f"dl-{int(datetime.now().timestamp())}",
        recipient="dl@test.com",
        channel="sms",
        payload="{}",
        max_retries=3,
    )
    task_id = task["id"]

    future = (datetime.now(timezone.utc) + timedelta(hours=1)).isoformat()
    db.update_task_state(task_id, "retrying", attempt_count=2, next_retry_at=future)

    conn = direct_conn(db_path)
    row = conn.execute("SELECT state, next_retry_at FROM tasks WHERE id = ?", (task_id,)).fetchone()
    print(f"dead_letter 前: state={row['state']} next_retry_at={row['next_retry_at'][:19] if row['next_retry_at'] else 'NULL'}")
    assert row["next_retry_at"] is not None, "测试设置失败"

    db.update_task_state(
        task_id=task_id,
        new_state="dead_letter",
        attempt_count=3,
        next_retry_at=None,
    )

    row = conn.execute("SELECT state, next_retry_at FROM tasks WHERE id = ?", (task_id,)).fetchone()
    print(f"dead_letter 后: state={row['state']} next_retry_at={row['next_retry_at']}")

    print("\n--- 检查点 ---")
    print(f"1. state: {row['state']} (期望 dead_letter)")
    print(f"2. next_retry_at: {row['next_retry_at']} (期望 NULL)")

    assert row["state"] == "dead_letter", f"FAIL: 状态应为 dead_letter，实际 {row['state']}"
    assert row["next_retry_at"] is None, f"FAIL: next_retry_at 应为 NULL，实际 {row['next_retry_at']}"

    conn.close()
    print("OK: BUG 2 修复验证通过 - next_retry_at 已清空")
    clean_db(db_path)

def test_bug3_manual_redelivery_isolation():
    print("\n" + "=" * 60)
    print("BUG 3 验证: 人工补发后不被自动处理，重启后一致")
    print("=" * 60)

    db_path = "test_bug3.db"
    clean_db(db_path)
    os.environ["NQ_DB_PATH"] = db_path

    import importlib
    import config
    import database
    import models
    importlib.reload(config)
    importlib.reload(database)
    importlib.reload(models)

    from database import Database, _WORKER_ACTIVE_STATES, _IDEMPOTENCY_ACTIVE_STATES
    from service import NotificationService
    from config import get_config
    from models import TaskState

    config = get_config()
    db = Database(config)
    svc = NotificationService(db, config)

    print(f"\n常量检查:")
    print(f"  _WORKER_ACTIVE_STATES (worker 处理): {[s.value for s in _WORKER_ACTIVE_STATES]}")
    print(f"  _IDEMPOTENCY_ACTIVE_STATES (幂等检查): {[s.value for s in _IDEMPOTENCY_ACTIVE_STATES]}")
    print(f"  MANUAL_REDELIVERY 在 worker 可处理状态中? {TaskState.MANUAL_REDELIVERY in _WORKER_ACTIVE_STATES}")
    print(f"  MANUAL_REDELIVERY 在幂等检查状态中? {TaskState.MANUAL_REDELIVERY in _IDEMPOTENCY_ACTIVE_STATES}")

    task, created = db.create_task(
        idempotency_key=f"mr-{int(datetime.now().timestamp())}",
        recipient="mr@test.com",
        channel="sms",
        payload="{}",
        max_retries=3,
    )
    task_id = task["id"]

    db.update_task_state(task_id, "dead_letter", attempt_count=3, next_retry_at=None)

    result = svc.manual_redelivery(task_id, "已复核，测试补发隔离")
    print(f"\n人工补发后: state={result.state.value} review_note={result.review_note}")
    print(f"  attempt_count={result.attempt_count} next_retry_at={result.next_retry_at[:19] if result.next_retry_at else 'NULL'}")

    print("\n--- 检查点 1: fetch_due_tasks 不返回 manual_redelivery ---")
    due = db.fetch_due_tasks(datetime.now(timezone.utc).isoformat(), limit=100)
    mr_due = [t for t in due if t["id"] == task_id]
    print(f"  fetch_due_tasks 返回的任务数: {len(due)}")
    print(f"  其中包含此 manual_redelivery 任务? {len(mr_due) > 0} (期望 False)")
    assert len(mr_due) == 0, "FAIL: fetch_due_tasks 不应返回 manual_redelivery 任务"

    print("\n--- 检查点 2: 幂等性检查仍包含 manual_redelivery ---")
    existing, created2 = db.create_task(
        idempotency_key=task["idempotency_key"],
        recipient="other@test.com",
        channel="sms",
        payload="{}",
        max_retries=3,
    )
    print(f"  同幂等键再次提交: created={created2} (期望 False)")
    assert not created2, "FAIL: 幂等性检查应对 manual_redelivery 状态生效"

    print("\n--- 检查点 3: 重启后数据保持一致 ---")
    del db
    del svc
    import importlib
    import database
    importlib.reload(database)
    from database import Database as Database2
    from service import NotificationService as Service2

    db2 = Database2(config)
    svc2 = Service2(db2, config)

    t = db2.get_task(task_id)
    print(f"  重启后查询: state={t['state']} review_note={t['review_note']}")
    print(f"  attempt_count={t['attempt_count']} next_retry_at={t['next_retry_at'][:19] if t['next_retry_at'] else 'NULL'}")

    assert t["state"] == "manual_redelivery", f"FAIL: 重启后状态应为 manual_redelivery，实际 {t['state']}"
    assert t["review_note"] == "已复核，测试补发隔离", "FAIL: 重启后 review_note 丢失"
    assert t["attempt_count"] == 0, f"FAIL: 重启后 attempt_count 应为 0，实际 {t['attempt_count']}"
    assert t["next_retry_at"] is not None, "FAIL: 重启后 next_retry_at 丢失"

    print("\n--- 检查点 4: 重启后仍不被 fetch_due_tasks 返回 ---")
    due2 = db2.fetch_due_tasks(datetime.now(timezone.utc).isoformat(), limit=100)
    mr_due2 = [tt for tt in due2 if tt["id"] == task_id]
    print(f"  重启后 fetch_due_tasks 包含此任务? {len(mr_due2) > 0} (期望 False)")
    assert len(mr_due2) == 0, "FAIL: 重启后 fetch_due_tasks 仍不应返回此任务"

    print("\n--- 检查点 5: trigger API 可以手动触发处理 ---")
    r = svc2.trigger_task(task_id)
    print(f"  trigger 后: state={r.state.value} attempt_count={r.attempt_count}")
    assert r.state.value == "delivered", f"FAIL: trigger 后应为 delivered，实际 {r.state.value}"
    assert r.attempt_count == 1, f"FAIL: attempt_count 应为 1，实际 {r.attempt_count}"

    logs = db2.get_attempt_logs(task_id)
    print(f"  trigger 后 attempt_logs: {len(logs)} 条")
    assert len(logs) == 1, f"FAIL: 应有 1 条日志，实际 {len(logs)}"
    assert logs[0]["sim_result"] == "success", f"FAIL: 日志应为 success，实际 {logs[0]['sim_result']}"

    print("OK: BUG 3 修复验证通过 - 人工补发状态隔离、重启一致、可手动触发")
    clean_db(db_path)


if __name__ == "__main__":
    tests = [
        test_bug1_concurrent_race,
        test_bug2_dead_letter_clear_next_retry,
        test_bug3_manual_redelivery_isolation,
    ]

    passed = 0
    failed = 0
    for test in tests:
        try:
            test()
            passed += 1
        except AssertionError as e:
            print(f"\nFAIL: {test.__name__} 断言失败: {e}")
            failed += 1
        except Exception as e:
            print(f"\nFAIL: {test.__name__} 异常: {type(e).__name__}: {e}")
            import traceback
            traceback.print_exc()
            failed += 1

    print("\n" + "=" * 60)
    print(f"BUG 修复验证结果: 通过 {passed} / {len(tests)}")
    if failed > 0:
        print(f"FAIL: 有 {failed} 个验证失败")
        sys.exit(1)
    else:
        print("OK: 全部 BUG 修复验证通过")
        sys.exit(0)
