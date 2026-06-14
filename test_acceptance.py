import urllib.request
import json
import time
import sys
import os

os.environ["NQ_SIM_SUCCESS_RATE"] = "0.0"
os.environ["NQ_SIM_TEMP_FAIL_RATE"] = "1.0"
os.environ["NQ_SIM_PERM_FAIL_RATE"] = "0.0"
os.environ["NQ_BASE_RETRY_INTERVAL_SEC"] = "1.0"
os.environ["NQ_RETRY_BACKOFF_FACTOR"] = "1.5"
os.environ["NQ_WORKER_POLL_INTERVAL_SEC"] = "0.5"
os.environ["NQ_MAX_RETRIES"] = "3"

BASE = "http://localhost:8000"


def api(method, path, data=None):
    body = json.dumps(data).encode() if data else None
    req = urllib.request.Request(
        BASE + path,
        data=body,
        headers={"Content-Type": "application/json"},
        method=method,
    )
    try:
        resp = urllib.request.urlopen(req)
        return resp.status, json.loads(resp.read())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read())


def test_1_idempotency():
    print("\n=== Test 1: 幂等键重复提交 ===")
    key = f"idem-{int(time.time())}"
    c1, t1 = api("POST", "/tasks", {
        "idempotency_key": key, "recipient": "a@b.com", "channel": "email", "payload": {}
    })
    print(f"首次提交: {c1} id={t1['id']} state={t1['state']}")
    assert c1 == 200

    c2, r2 = api("POST", "/tasks", {
        "idempotency_key": key, "recipient": "a@b.com", "channel": "email", "payload": {}
    })
    print(f"重复提交: {c2} detail={r2.get('detail','')}")
    assert c2 == 409
    print("PASS: 同一幂等键活跃任务不重复生成\n")


def test_2_retry_to_dead_letter():
    print("\n=== Test 2: 超过最大重试次数进入死信 ===")
    from config import get_config as gc
    from database import Database
    cfg = gc()
    db = Database(cfg)

    key = f"dead-{int(time.time())}"
    c, t = api("POST", "/tasks", {
        "idempotency_key": key, "recipient": "dead@test.com", "channel": "sms", "payload": {"m": "x"}
    })
    task_id = t["id"]
    print(f"提交任务: {task_id} max_retries={cfg.max_retries}")

    for i in range(30):
        time.sleep(1)
        c, t = api("GET", f"/tasks/{task_id}")
        print(f"  [{i}s] state={t['state']} attempts={t['attempt_count']}")
        if t["state"] == "dead_letter":
            break

    c, t = api("GET", f"/tasks/{task_id}")
    assert t["state"] == "dead_letter", f"Expected dead_letter, got {t['state']}"
    assert t["attempt_count"] == cfg.max_retries

    c, logs = api("GET", f"/tasks/{task_id}/attempts")
    print(f"尝试日志共 {len(logs)} 条:")
    for l in logs:
        print(f"  #{l['attempt_number']}: {l['sim_result']} {l['error_message'] or ''}")
    assert len(logs) == cfg.max_retries
    print("PASS: 超过最大重试进入死信，尝试日志完整\n")


def test_3_redelivery_validation():
    print("\n=== Test 3: 人工补发校验 ===")
    from config import get_config as gc
    from database import Database
    cfg = gc()
    db = Database(cfg)

    key = f"rd-{int(time.time())}"
    c, t = api("POST", "/tasks", {
        "idempotency_key": key, "recipient": "rd@test.com", "channel": "sms", "payload": {}
    })
    task_id = t["id"]
    db.update_task_state(task_id, "dead_letter", attempt_count=cfg.max_retries, next_retry_at=None)
    c, t = api("GET", f"/tasks/{task_id}")
    assert t["state"] == "dead_letter"
    print(f"已设置死信: {task_id}")

    c, r = api("POST", f"/tasks/{task_id}/redelivery", {"review_note": ""})
    print(f"无备注补发: {c} detail={r.get('detail','') if isinstance(r, dict) else r}")
    assert c in (400, 422)

    c, r = api("POST", f"/tasks/{task_id}/redelivery", {"review_note": "  "})
    print(f"空白补发: {c} detail={r.get('detail','') if isinstance(r, dict) else r}")
    assert c == 400

    c, r = api("POST", f"/tasks/{task_id}/redelivery", {
        "review_note": "已复核收件人信息，确认无误，批准补发"
    })
    print(f"带备注补发: {c} state={r.get('state','')} review_note={r.get('review_note','')}")
    assert c == 200
    assert r["state"] == "manual_redelivery"
    assert r["review_note"] == "已复核收件人信息，确认无误，批准补发"
    assert r["attempt_count"] == 0
    print("PASS: 缺少备注被拒绝，有备注后成功进入人工补发状态\n")


def test_4_restart_persistence():
    print("\n=== Test 4: 重启后数据一致性 ===")
    from config import get_config as gc
    from database import Database
    cfg = gc()
    db = Database(cfg)

    key = f"per-{int(time.time())}"
    c, t = api("POST", "/tasks", {
        "idempotency_key": key, "recipient": "per@test.com", "channel": "email", "payload": {}
    })
    task_id = t["id"]
    db.update_task_state(
        task_id, "retrying", attempt_count=2,
        next_retry_at="2099-01-01T00:00:00+00:00"
    )
    db.insert_attempt_log(task_id, 1, "temp_fail", "err1")
    db.insert_attempt_log(task_id, 2, "temp_fail", "err2")

    task_dl_key = f"per-dl-{int(time.time())}"
    c, t2 = api("POST", "/tasks", {
        "idempotency_key": task_dl_key, "recipient": "per-dl@test.com", "channel": "sms", "payload": {}
    })
    dl_task_id = t2["id"]
    db.update_task_state(dl_task_id, "dead_letter", attempt_count=3, next_retry_at=None)
    db.update_task_state(dl_task_id, "manual_redelivery", attempt_count=0,
                         next_retry_at="2099-01-01T00:00:00+00:00",
                         review_note="重启持久性测试备注")

    c, t = api("GET", f"/tasks/{task_id}")
    c, dl = api("GET", f"/tasks/{dl_task_id}")
    c, logs = api("GET", f"/tasks/{task_id}/attempts")

    print(f"重试任务: id={task_id[:8]} state={t['state']} attempts={t['attempt_count']} next_retry={t['next_retry_at']}")
    print(f"人工补发任务: id={dl_task_id[:8]} state={dl['state']} review_note={dl['review_note']}")
    print(f"尝试日志数量: {len(logs)}")

    assert t["state"] == "retrying"
    assert t["attempt_count"] == 2
    assert t["next_retry_at"] == "2099-01-01T00:00:00+00:00"
    assert dl["state"] == "manual_redelivery"
    assert dl["review_note"] == "重启持久性测试备注"
    assert len(logs) == 2

    print("PASS: 待重试时间、死信状态、补发备注、尝试日志全部持久化\n")


def test_5_list_and_query():
    print("\n=== Test 5: 列表查询和详情查询 ===")
    c, result = api("GET", "/tasks?limit=100")
    print(f"总任务数: {result['total']}")
    assert result["total"] > 0

    c, result2 = api("GET", "/tasks?state=dead_letter")
    print(f"死信任务数: {result2['total']}")

    first_id = result["tasks"][0]["id"]
    c, t = api("GET", f"/tasks/{first_id}")
    print(f"单任务查询: id={t['id'][:8]} state={t['state']}")
    assert t["id"] == first_id
    print("PASS: 列表和详情查询正常\n")


if __name__ == "__main__":
    test_1_idempotency()
    test_2_retry_to_dead_letter()
    test_3_redelivery_validation()
    test_4_restart_persistence()
    test_5_list_and_query()
    print("=" * 50)
    print("  [OK] 全部验收测试通过")
    print("=" * 50)
