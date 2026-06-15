import urllib.request
import json
import time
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

BASE = "http://localhost:8001"
DB_PATH = "notify_queue.db"


def api(method, path, data=None):
    body = json.dumps(data).encode() if data else None
    req = urllib.request.Request(
        BASE + path,
        data=body,
        headers={"Content-Type": "application/json"},
        method=method,
    )
    try:
        resp = urllib.request.urlopen(req, timeout=10)
        return resp.status, json.loads(resp.read())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read())


def direct_db():
    conn = sqlite3.connect(DB_PATH, timeout=10)
    conn.row_factory = sqlite3.Row
    return conn


def test_concurrent_worker_race():
    print("\n" + "=" * 60)
    print("TEST 1: 双 worker 竞争同一条到期任务（复现重复日志）")
    print("=" * 60)

    conn = direct_db()

    key = f"race-{int(time.time())}"
    task_id = f"race-{int(time.time()*1000)}"
    now = datetime.now(timezone.utc).isoformat()
    far_future = (datetime.now(timezone.utc) + timedelta(days=1)).isoformat()

    conn.execute(
        "INSERT INTO tasks (id, idempotency_key, recipient, channel, payload, state, attempt_count, max_retries, next_retry_at, created_at, updated_at) "
        "VALUES (?, ?, ?, ?, '{}', 'pending', 0, 3, ?, ?, ?)",
        (task_id, key, "race@test.com", "sms", far_future, now, now),
    )
    conn.commit()

    row = conn.execute("SELECT * FROM tasks WHERE id = ?", (task_id,)).fetchone()
    print(f"预置任务: id={task_id[:12]} state={row['state']} next_retry_at={row['next_retry_at'][:19]}")
    assert row["next_retry_at"] is not None
    conn.close()

    from database import Database
    from service import NotificationService
    from config import get_config

    config = get_config()
    db = Database(config)
    svc = NotificationService(db, config)

    results = []
    errors = []

    def worker_fn(worker_id):
        try:
            due = db.fetch_due_tasks(datetime.now(timezone.utc).isoformat(), limit=10)
            print(f"Worker {worker_id}: fetched {len(due)} tasks")
            for task in due:
                if task["id"] == task_id:
                    print(f"Worker {worker_id}: attempting to claim task {task_id[:8]}")
                    claimed = db.claim_task(task["id"], task.get("next_retry_at"))
                    if not claimed:
                        print(f"Worker {worker_id}: claim failed, task already taken")
                        return
                    print(f"Worker {worker_id}: claim succeeded, processing task {task_id[:8]}")
                    r = svc.process_task(task_id)
                    results.append((worker_id, r))
                    return
        except Exception as e:
            errors.append((worker_id, e))

    time.sleep(0.5)

    conn = direct_db()
    conn.execute(
        "UPDATE tasks SET next_retry_at = ? WHERE id = ?",
        (datetime.now(timezone.utc).isoformat(), task_id),
    )
    conn.commit()
    conn.close()

    threads = [
        threading.Thread(target=worker_fn, args=("W1",)),
        threading.Thread(target=worker_fn, args=("W2",)),
    ]

    print("\n更新 next_retry_at 为当前时间，启动两个 worker 线程同时处理...")
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    if errors:
        for wid, e in errors:
            print(f"Worker {wid} 异常: {e}")

    print(f"\n处理结果: {len(results)} 个 worker 完成了 process_task")
    for wid, r in results:
        print(f"  Worker {wid}: state={r.state.value} attempts={r.attempt_count}")

    conn = direct_db()
    row = conn.execute("SELECT * FROM tasks WHERE id = ?", (task_id,)).fetchone()
    logs = conn.execute(
        "SELECT * FROM attempt_logs WHERE task_id = ? ORDER BY attempt_number",
        (task_id,),
    ).fetchall()
    conn.close()

    print(f"\n最终状态: state={row['state']} attempt_count={row['attempt_count']}")
    print(f"attempt_logs 条数: {len(logs)}")
    attempt_numbers = [l["attempt_number"] for l in logs]
    sim_results = [l["sim_result"] for l in logs]
    success_count = sum(1 for r in sim_results if r == "success")

    for l in logs:
        print(f"  #{l['attempt_number']}: {l['sim_result']} {l['error_message'] or ''}")

    print("\n--- 检查点 ---")
    print(f"1. attempt_number 序列: {attempt_numbers}")
    print(f"   无重复: {len(attempt_numbers) == len(set(attempt_numbers))}")
    print(f"2. success 日志条数: {success_count} (期望 1)")
    print(f"3. attempt_count: {row['attempt_count']} (期望 1)")
    print(f"4. 最终状态: {row['state']} (期望 delivered)")

    has_duplicate = len(attempt_numbers) != len(set(attempt_numbers))
    success_ok = success_count == 1
    attempt_count_ok = row["attempt_count"] == 1
    state_ok = row["state"] == "delivered"

    if has_duplicate:
        print("FAIL: attempt_number 有重复，说明两个 worker 都处理了同一条任务")
    if success_count > 1:
        print(f"FAIL: 有 {success_count} 条 success 日志，重复投递")
    if success_count == 0:
        print(f"FAIL: 没有 success 日志")
    if row["attempt_count"] != 1:
        print(f"FAIL: attempt_count 应为 1，实际 {row['attempt_count']}")
    if row["state"] != "delivered":
        print(f"FAIL: 状态应为 delivered，实际 {row['state']}")

    assert not has_duplicate, f"attempt_number 重复: {attempt_numbers}"
    assert success_ok, f"success 日志应为 1 条，实际 {success_count}"
    assert attempt_count_ok, f"attempt_count 应为 1，实际 {row['attempt_count']}"
    assert state_ok, f"状态应为 delivered，实际 {row['state']}"

    print("OK: 无重复日志，单次投递成功\n")


def test_dead_letter_clear_next_retry():
    print("\n" + "=" * 60)
    print("TEST 2: dead_letter 状态 next_retry_at 必须清空")
    print("=" * 60)

    conn = direct_db()

    key = f"dl-{int(time.time())}"
    task_id = f"dl-test-{int(time.time()*1000)}"
    now = datetime.now(timezone.utc).isoformat()
    future = (datetime.now(timezone.utc) + timedelta(hours=1)).isoformat()

    conn.execute(
        "INSERT INTO tasks (id, idempotency_key, recipient, channel, payload, state, attempt_count, max_retries, next_retry_at, created_at, updated_at) "
        "VALUES (?, ?, ?, ?, '{}', 'retrying', 2, 3, ?, ?, ?)",
        (task_id, key, "dl@test.com", "sms", future, now, now),
    )
    conn.commit()

    row = conn.execute(
        "SELECT id, state, next_retry_at FROM tasks WHERE id = ?", (task_id,),
    ).fetchone()
    print(f"设置前: id={row['id'][:12]} state={row['state']} next_retry_at={row['next_retry_at'][:19]}")
    assert row["next_retry_at"] is not None, "测试设置错误：next_retry_at 应该有值"

    from database import Database
    from config import get_config

    db = Database(get_config())
    db.update_task_state(
        task_id=task_id,
        new_state="dead_letter",
        attempt_count=3,
        next_retry_at=None,
    )

    row = conn.execute(
        "SELECT id, state, next_retry_at FROM tasks WHERE id = ?", (task_id,),
    ).fetchone()

    print(f"设置后: id={row['id'][:12]} state={row['state']} next_retry_at={row['next_retry_at']}")

    print("\n--- 检查点 ---")
    print(f"1. state: {row['state']} (期望 dead_letter)")
    print(f"2. next_retry_at: {row['next_retry_at']} (期望 NULL)")

    assert row["state"] == "dead_letter", f"FAIL: 状态应为 dead_letter，实际 {row['state']}"
    assert row["next_retry_at"] is None, f"FAIL: next_retry_at 应为 NULL，实际 {row['next_retry_at']}"

    print("OK: dead_letter 状态 next_retry_at 已清空\n")

    conn.close()


def test_manual_redelivery_not_auto_processed():
    print("\n" + "=" * 60)
    print("TEST 3: 人工补发后重启不能被自动重试")
    print("=" * 60)

    key = f"mr-{int(time.time())}"
    c, task = api("POST", "/tasks", {
        "idempotency_key": key,
        "recipient": "mr@test.com",
        "channel": "sms",
        "payload": {"msg": "manual redelivery test"},
    })
    task_id = task["id"]
    print(f"创建任务: {task_id}")

    conn = direct_db()
    conn.execute(
        "UPDATE tasks SET state = 'dead_letter', attempt_count = 3, next_retry_at = NULL WHERE id = ?",
        (task_id,),
    )
    conn.commit()

    c, t = api("GET", f"/tasks/{task_id}")
    assert t["state"] == "dead_letter", f"设置失败: {t['state']}"
    print(f"已设置为 dead_letter")

    c, t = api("POST", f"/tasks/{task_id}/redelivery", {
        "review_note": "已复核，测试人工补发持久性"
    })
    assert t["state"] == "manual_redelivery"
    print(f"已人工补发，状态: {t['state']} review_note={t['review_note']}")

    mr_task_id = task_id
    original_attempt_count = t["attempt_count"]
    original_review_note = t["review_note"]
    original_next_retry = t["next_retry_at"]

    print(f"\n等待 5 秒，观察是否被自动处理...")
    for i in range(5):
        time.sleep(1)
        c, t = api("GET", f"/tasks/{mr_task_id}")
        print(f"  [{i+1}s] state={t['state']} attempts={t['attempt_count']}")

    c, t = api("GET", f"/tasks/{mr_task_id}")
    c, logs = api("GET", f"/tasks/{mr_task_id}/attempts")

    print(f"\n--- 检查点 ---")
    print(f"1. 状态: {t['state']} (期望保持 manual_redelivery)")
    print(f"2. attempt_count: {t['attempt_count']} (期望保持 {original_attempt_count})")
    print(f"3. review_note: {t['review_note']} (期望保持 '{original_review_note}')")
    print(f"4. attempt_log 条数: {len(logs)} (期望 0)")

    assert t["state"] == "manual_redelivery", f"FAIL: 状态不应改变，实际 {t['state']}"
    assert t["attempt_count"] == original_attempt_count, f"FAIL: attempt_count 不应变化，实际 {t['attempt_count']}"
    assert t["review_note"] == original_review_note, f"FAIL: review_note 不应变化"
    assert len(logs) == 0, f"FAIL: 不应有 attempt_log，实际有 {len(logs)} 条"

    print("OK: 人工补发状态未被自动处理\n")


def test_regression_success_delivery():
    print("\n" + "=" * 60)
    print("REGRESSION 1: 成功投递通路")
    print("=" * 60)

    key = f"reg-succ-{int(time.time())}"
    c, task = api("POST", "/tasks", {
        "idempotency_key": key,
        "recipient": "reg@test.com",
        "channel": "sms",
        "payload": {"msg": "regression success"},
    })
    task_id = task["id"]
    print(f"提交任务: {task_id}")

    for i in range(10):
        time.sleep(0.5)
        c, t = api("GET", f"/tasks/{task_id}")
        if t["state"] == "delivered":
            break

    c, t = api("GET", f"/tasks/{task_id}")
    c, logs = api("GET", f"/tasks/{task_id}/attempts")

    print(f"状态: {t['state']} attempts={t['attempt_count']}")
    print(f"日志条数: {len(logs)}")

    assert t["state"] == "delivered", f"FAIL: 状态应为 delivered，实际 {t['state']}"
    assert t["attempt_count"] >= 1, f"FAIL: attempt_count 至少为 1"
    assert len(logs) == t["attempt_count"], f"FAIL: 日志条数应等于 attempt_count"
    assert logs[-1]["sim_result"] == "success", f"FAIL: 最后一条应为 success"

    print("OK: 成功投递通路正常\n")


def test_regression_retry():
    print("\n" + "=" * 60)
    print("REGRESSION 2: 失败重试通路（临时失败后成功）")
    print("=" * 60)

    conn = direct_db()

    key = f"reg-retry-{int(time.time())}"
    task_id = f"reg-retry-{int(time.time()*1000)}"
    now = datetime.now(timezone.utc).isoformat()
    far_future = (datetime.now(timezone.utc) + timedelta(days=1)).isoformat()

    conn.execute(
        "INSERT INTO tasks (id, idempotency_key, recipient, channel, payload, state, attempt_count, max_retries, next_retry_at, created_at, updated_at) "
        "VALUES (?, ?, ?, ?, '{}', 'retrying', 1, 3, ?, ?, ?)",
        (task_id, key, "retry@test.com", "sms", far_future, now, now),
    )
    conn.commit()

    row = conn.execute("SELECT * FROM tasks WHERE id = ?", (task_id,)).fetchone()
    print(f"预置任务: id={task_id[:16]} state={row['state']} attempt_count={row['attempt_count']}")

    print("\n插入一条 temp_fail 尝试日志，模拟之前的失败...")
    conn.execute(
        "INSERT INTO attempt_logs (task_id, attempt_number, sim_result, error_message, created_at) "
        "VALUES (?, 1, 'temp_fail', 'Temporary failure: simulated timeout', ?)",
        (task_id, now),
    )
    conn.commit()

    print("更新 next_retry_at 为当前时间，让 worker 处理...")
    now_iso = datetime.now(timezone.utc).isoformat()
    conn.execute(
        "UPDATE tasks SET next_retry_at = ? WHERE id = ?",
        (now_iso, task_id),
    )
    conn.commit()

    print("等待 worker 处理（预计会成功，因为服务器配置 100% 成功率）...")
    for i in range(10):
        time.sleep(0.5)
        c, t = api("GET", f"/tasks/{task_id}")
        if t["state"] == "delivered":
            break

    c, t = api("GET", f"/tasks/{task_id}")
    c, logs = api("GET", f"/tasks/{task_id}/attempts")

    print(f"状态: {t['state']} attempts={t['attempt_count']}")
    print(f"日志条数: {len(logs)}")
    for l in logs:
        print(f"  #{l['attempt_number']}: {l['sim_result']} {l['error_message'] or ''}")

    has_temp_fail = any(l["sim_result"] == "temp_fail" for l in logs)
    has_success = logs[-1]["sim_result"] == "success"
    attempt_count_ok = t["attempt_count"] == 2
    attempt_numbers_ok = [l["attempt_number"] for l in logs] == [1, 2]

    print("\n--- 检查点 ---")
    print(f"1. 有 temp_fail: {has_temp_fail} (期望 True)")
    print(f"2. 最后是 success: {has_success} (期望 True)")
    print(f"3. attempt_count: {t['attempt_count']} (期望 2)")
    print(f"4. attempt_number 序列: {[l['attempt_number'] for l in logs]} (期望 [1, 2])")
    print(f"5. 状态: {t['state']} (期望 delivered)")

    assert has_temp_fail, f"FAIL: 应该有 temp_fail"
    assert has_success, f"FAIL: 最后应该 success"
    assert attempt_count_ok, f"FAIL: attempt_count 应为 2，实际 {t['attempt_count']}"
    assert attempt_numbers_ok, f"FAIL: attempt_number 序列应为 [1, 2]，实际 {[l['attempt_number'] for l in logs]}"
    assert t["state"] == "delivered", f"FAIL: 最终应为 delivered"

    print("OK: 失败重试通路正常\n")
    conn.close()


def test_regression_idempotency():
    print("\n" + "=" * 60)
    print("REGRESSION 3: 幂等提交")
    print("=" * 60)

    conn = direct_db()

    key = f"reg-idem-{int(time.time())}"
    c1, t1 = api("POST", "/tasks", {
        "idempotency_key": key,
        "recipient": "idem@test.com",
        "channel": "sms",
        "payload": {},
    })
    task_id = t1["id"]
    print(f"第一次提交: {c1} id={task_id[:16]}")

    far_future = (datetime.now(timezone.utc) + timedelta(days=1)).isoformat()
    conn.execute(
        "UPDATE tasks SET next_retry_at = ? WHERE id = ?",
        (far_future, task_id),
    )
    conn.commit()
    print(f"设置 next_retry_at 为未来时间，保持 pending 状态不被自动处理")

    time.sleep(0.5)

    c2, r2 = api("POST", "/tasks", {
        "idempotency_key": key,
        "recipient": "idem@test.com",
        "channel": "sms",
        "payload": {},
    })
    print(f"第二次提交: {c2}")

    c, result = api("GET", "/tasks")
    idem_tasks = [t for t in result["tasks"] if t["idempotency_key"] == key and t["state"] in ("pending", "retrying", "manual_redelivery")]
    print(f"当前活跃任务数: {len(idem_tasks)}")

    print("\n--- 检查点 ---")
    print(f"1. 第一次提交状态: {c1} (期望 200)")
    print(f"2. 第二次提交状态: {c2} (期望 409)")
    print(f"3. 同幂等键活跃任务数: {len(idem_tasks)} (期望 1)")

    assert c1 == 200, f"FAIL: 第一次提交应返回 200，实际 {c1}"
    assert c2 == 409, f"FAIL: 第二次提交应返回 409，实际 {c2}"
    assert len(idem_tasks) == 1, f"FAIL: 活跃任务应只有 1 条，实际 {len(idem_tasks)}"

    print("OK: 幂等提交通路正常\n")
    conn.close()


if __name__ == "__main__":
    test_mode = sys.argv[1] if len(sys.argv) > 1 else "all"

    tests = []
    if test_mode == "all":
        tests = [
            test_concurrent_worker_race,
            test_dead_letter_clear_next_retry,
            test_manual_redelivery_not_auto_processed,
            test_regression_success_delivery,
            test_regression_retry,
            test_regression_idempotency,
        ]
    elif test_mode == "race":
        tests = [test_concurrent_worker_race]
    elif test_mode == "deadletter":
        tests = [test_dead_letter_clear_next_retry]
    elif test_mode == "manual":
        tests = [test_manual_redelivery_not_auto_processed]
    elif test_mode == "regression":
        tests = [
            test_regression_success_delivery,
            test_regression_retry,
            test_regression_idempotency,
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

    print("=" * 60)
    print(f"测试结果: 通过 {passed} / {len(tests)}")
    if failed > 0:
        print(f"FAIL: 有 {failed} 个测试失败")
        sys.exit(1)
    else:
        print("OK: 全部测试通过")
        sys.exit(0)
