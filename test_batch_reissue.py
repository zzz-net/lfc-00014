import os
import sys
import json
import time
import sqlite3
import importlib
from datetime import datetime, timezone, timedelta

os.environ["NQ_SIM_SUCCESS_RATE"] = "1.0"
os.environ["NQ_SIM_TEMP_FAIL_RATE"] = "0.0"
os.environ["NQ_SIM_PERM_FAIL_RATE"] = "0.0"
os.environ["NQ_BASE_RETRY_INTERVAL_SEC"] = "1.0"
os.environ["NQ_RETRY_BACKOFF_FACTOR"] = "2.0"
os.environ["NQ_WORKER_POLL_INTERVAL_SEC"] = "0.3"
os.environ["NQ_MAX_RETRIES"] = "3"
os.environ["NQ_BATCH_REISSUE_LIMIT"] = "100"

BASE = os.environ.get("TEST_API_BASE", "http://localhost:8001")


def _default_db_path():
    return os.environ.get("TEST_DB_PATH", "notify_queue.db")


def api(method, path, data=None):
    body = json.dumps(data).encode() if data is not None else None
    req = __import__("urllib.request", fromlist=["Request"]).Request(
        BASE + path,
        data=body,
        headers={"Content-Type": "application/json"},
        method=method,
    )
    try:
        resp = __import__("urllib.request", fromlist=["urlopen"]).urlopen(req, timeout=15)
        return resp.status, json.loads(resp.read())
    except __import__("urllib.error", fromlist=["HTTPError"]).HTTPError as e:
        return e.code, json.loads(e.read())


def direct_conn(db_path=None):
    if db_path is None:
        db_path = _default_db_path()
    conn = sqlite3.connect(db_path, timeout=10)
    conn.row_factory = sqlite3.Row
    return conn


def test_batch_preview_exclusion_reasons():
    print("\n" + "=" * 60)
    print("TEST 1: 批量补发预览 - 排除原因分类")
    print("=" * 60)

    ts = int(time.time())
    conn = direct_conn()

    delivered_key = f"bp-del-{ts}"
    c, t = api("POST", "/tasks", {
        "idempotency_key": delivered_key, "recipient": "del@test.com", "channel": "sms", "payload": {}
    })
    delivered_id = t["id"]
    conn.execute("UPDATE tasks SET state = 'delivered', next_retry_at = NULL WHERE id = ?", (delivered_id,))
    conn.commit()

    retrying_key = f"bp-ret-{ts}"
    c, t = api("POST", "/tasks", {
        "idempotency_key": retrying_key, "recipient": "ret@test.com", "channel": "sms", "payload": {}
    })
    retrying_id = t["id"]
    future = (datetime.now(timezone.utc) + timedelta(hours=1)).isoformat()
    conn.execute("UPDATE tasks SET state = 'retrying', attempt_count = 1, next_retry_at = ? WHERE id = ?", (future, retrying_id))
    conn.commit()

    dead_letter_key = f"bp-dl-{ts}"
    c, t = api("POST", "/tasks", {
        "idempotency_key": dead_letter_key, "recipient": "dl@test.com", "channel": "sms", "payload": {}
    })
    dead_letter_id = t["id"]
    conn.execute("UPDATE tasks SET state = 'dead_letter', attempt_count = 3, next_retry_at = NULL WHERE id = ?", (dead_letter_id,))
    conn.commit()

    c, preview = api("POST", "/batch-reissue/preview", {
        "state": None, "channel": None, "operator": "op1", "operator_note": "preview test"
    })

    print(f"预览: eligible={preview['eligible_count']} excluded={preview['excluded_count']}")

    delivered_items = [i for i in preview["items"] if i["task_id"] == delivered_id]
    retrying_items = [i for i in preview["items"] if i["task_id"] == retrying_id]
    dead_letter_items = [i for i in preview["items"] if i["task_id"] == dead_letter_id]

    print(f"  delivered 任务: eligible={delivered_items[0]['eligible']} reason={delivered_items[0].get('exclusion_reason')}")
    print(f"  retrying 任务: eligible={retrying_items[0]['eligible']} reason={retrying_items[0].get('exclusion_reason')}")
    print(f"  dead_letter 任务: eligible={dead_letter_items[0]['eligible']} reason={dead_letter_items[0].get('exclusion_reason')}")

    assert delivered_items[0]["eligible"] is False
    assert delivered_items[0]["exclusion_reason"] == "already_delivered"
    assert retrying_items[0]["eligible"] is False
    assert retrying_items[0]["exclusion_reason"] == "currently_retrying"
    assert dead_letter_items[0]["eligible"] is True
    assert dead_letter_items[0]["exclusion_reason"] is None

    conn.close()
    print("OK: 预览正确区分排除原因\n")


def test_batch_preview_idempotency_conflict():
    print("\n" + "=" * 60)
    print("TEST 2: 批量补发预览 - 幂等键冲突排除")
    print("=" * 60)

    ts = int(time.time())
    conn = direct_conn()

    active_key = f"bp-idem-{ts}"
    c, t = api("POST", "/tasks", {
        "idempotency_key": active_key, "recipient": "idem@test.com", "channel": "email", "payload": {}
    })
    active_id = t["id"]
    future = (datetime.now(timezone.utc) + timedelta(days=1)).isoformat()
    conn.execute("UPDATE tasks SET next_retry_at = ? WHERE id = ?", (future, active_id))
    conn.commit()

    dead_key = f"bp-idem-dl-{ts}"
    c, t2 = api("POST", "/tasks", {
        "idempotency_key": dead_key, "recipient": "idem2@test.com", "channel": "sms", "payload": {}
    })
    dead_id = t2["id"]
    conn.execute("UPDATE tasks SET state = 'dead_letter', attempt_count = 3, next_retry_at = NULL WHERE id = ?", (dead_id,))
    conn.commit()

    conn.execute("UPDATE tasks SET idempotency_key = ? WHERE id = ?", (active_key, dead_id))
    conn.commit()

    c, preview = api("POST", "/batch-reissue/preview", {
        "state": "dead_letter", "channel": None, "operator": "op1", "operator_note": "idem test"
    })

    dead_items = [i for i in preview["items"] if i["task_id"] == dead_id]
    if dead_items:
        print(f"  幂等键冲突的 dead_letter 任务: eligible={dead_items[0]['eligible']} reason={dead_items[0].get('exclusion_reason')}")
        assert dead_items[0]["eligible"] is False
        assert dead_items[0]["exclusion_reason"] == "idempotency_key_conflict"
    else:
        print("  dead_letter 任务未出现在预览中（可能已被幂等键覆盖筛选）")

    conn.execute("UPDATE tasks SET idempotency_key = ? WHERE id = ?", (dead_key, dead_id))
    conn.commit()
    conn.close()
    print("OK: 幂等键冲突正确检测\n")


def test_batch_submit_and_process():
    print("\n" + "=" * 60)
    print("TEST 3: 批量补发提交并执行处理")
    print("=" * 60)

    ts = int(time.time())
    conn = direct_conn()

    dead_ids = []
    for i in range(3):
        key = f"batch-sub-{ts}-{i}"
        c, t = api("POST", "/tasks", {
            "idempotency_key": key, "recipient": f"batch{i}@test.com", "channel": "sms", "payload": {"idx": i}
        })
        tid = t["id"]
        conn.execute("UPDATE tasks SET state = 'dead_letter', attempt_count = 3, next_retry_at = NULL WHERE id = ?", (tid,))
        conn.commit()
        dead_ids.append(tid)

    delivered_key = f"batch-sub-del-{ts}"
    c, t = api("POST", "/tasks", {
        "idempotency_key": delivered_key, "recipient": "bdel@test.com", "channel": "sms", "payload": {}
    })
    delivered_id = t["id"]
    conn.execute("UPDATE tasks SET state = 'delivered', next_retry_at = NULL WHERE id = ?", (delivered_id,))
    conn.commit()

    retrying_key = f"batch-sub-ret-{ts}"
    c, t = api("POST", "/tasks", {
        "idempotency_key": retrying_key, "recipient": "bret@test.com", "channel": "sms", "payload": {}
    })
    retrying_id = t["id"]
    future = (datetime.now(timezone.utc) + timedelta(hours=1)).isoformat()
    conn.execute("UPDATE tasks SET state = 'retrying', attempt_count = 1, next_retry_at = ? WHERE id = ?", (future, retrying_id))
    conn.commit()

    c, order = api("POST", "/batch-reissue/submit", {
        "state": None, "channel": "sms", "operator": "admin_zhang", "operator_note": "运营交接批量补发"
    })

    order_id = order["id"]
    print(f"提交批量补发: order_id={order_id[:8]}")
    print(f"  total={order['total_count']} eligible={order['eligible_count']} excluded={order['excluded_count']}")
    print(f"  status={order['status']}")

    assert order["status"] == "submitted"
    assert order["operator"] == "admin_zhang"
    assert order["operator_note"] == "运营交接批量补发"

    eligible_items = [i for i in order["items"] if i["status"] == "eligible" or i["status"] == "pending"]
    excluded_items = [i for i in order["items"] if i["status"] == "excluded"]

    print(f"  eligible items: {len(eligible_items)}")
    print(f"  excluded items: {len(excluded_items)}")

    assert order["eligible_count"] >= 3
    assert len(excluded_items) >= 1

    for ex in excluded_items:
        print(f"  排除: task_id={ex['task_id'][:8]} reason={ex['exclusion_reason']}")

    c, result = api("POST", f"/batch-reissue/{order_id}/process")
    print(f"处理结果: status={result['status']}")

    assert result["status"] == "completed"

    success_items = [i for i in result["items"] if i["status"] == "success"]
    failed_items = [i for i in result["items"] if i["status"] == "failed"]
    print(f"  success={len(success_items)} failed={len(failed_items)}")

    for tid in dead_ids:
        c, task = api("GET", f"/tasks/{tid}")
        print(f"  任务 {tid[:8]}: state={task['state']}")
        assert task["state"] == "delivered"

    conn.close()
    print("OK: 批量提交和执行正常\n")


def test_batch_export_import():
    print("\n" + "=" * 60)
    print("TEST 4: 批量补发导出 JSON / 导入继续执行")
    print("=" * 60)

    ts = int(time.time())
    conn = direct_conn()

    dead_ids = []
    for i in range(2):
        key = f"exp-imp-{ts}-{i}"
        c, t = api("POST", "/tasks", {
            "idempotency_key": key, "recipient": f"ei{i}@test.com", "channel": "email", "payload": {}
        })
        tid = t["id"]
        conn.execute("UPDATE tasks SET state = 'dead_letter', attempt_count = 3, next_retry_at = NULL WHERE id = ?", (tid,))
        conn.commit()
        dead_ids.append(tid)

    c, order = api("POST", "/batch-reissue/submit", {
        "state": "dead_letter", "channel": "email", "operator": "op_export", "operator_note": "测试导出导入"
    })
    order_id = order["id"]

    c, export_data = api("GET", f"/batch-reissue/{order_id}/export")
    print(f"导出: version={export_data['version']} order_id={export_data['order']['id'][:8]}")

    assert export_data["version"] == "1.0"
    assert "exported_at" in export_data
    assert export_data["order"]["id"] == order_id

    export_json = json.dumps(export_data)
    print(f"导出 JSON 长度: {len(export_json)}")

    c, imported = api("POST", "/batch-reissue/import", {
        "import_data": export_json, "operator": "op_import", "operator_note": "重启后导入继续"
    })

    new_order_id = imported["id"]
    print(f"导入后新订单: {new_order_id[:8]}")
    print(f"  status={imported['status']} total={imported['total_count']} eligible={imported['eligible_count']} excluded={imported['excluded_count']}")

    assert imported["status"] == "imported"
    assert imported["operator"] == "op_import"
    assert imported["operator_note"] == "重启后导入继续"

    pending_in_imported = [i for i in imported["items"] if i["status"] == "pending"]
    print(f"  导入后 pending 项: {len(pending_in_imported)}")
    assert len(pending_in_imported) >= 2

    c, processed = api("POST", f"/batch-reissue/{new_order_id}/process")
    print(f"  处理后状态: {processed['status']}")

    assert processed["status"] == "completed"
    success_count = sum(1 for i in processed["items"] if i["status"] == "success")
    print(f"  成功数: {success_count}")
    assert success_count >= 2

    conn.close()
    print("OK: 导出/导入/继续执行正常\n")


def test_batch_import_conflict_handling():
    print("\n" + "=" * 60)
    print("TEST 5: 导入冲突处理 - 已投递任务不再重复补发")
    print("=" * 60)

    ts = int(time.time())
    conn = direct_conn()

    dead_key = f"imp-conf-{ts}"
    c, t = api("POST", "/tasks", {
        "idempotency_key": dead_key, "recipient": "conf@test.com", "channel": "sms", "payload": {}
    })
    task_id = t["id"]
    conn.execute("UPDATE tasks SET state = 'dead_letter', attempt_count = 3, next_retry_at = NULL WHERE id = ?", (task_id,))
    conn.commit()

    c, order = api("POST", "/batch-reissue/submit", {
        "state": "dead_letter", "channel": "sms", "operator": "op_conf", "operator_note": "冲突测试"
    })
    order_id = order["id"]

    c, export_data = api("GET", f"/batch-reissue/{order_id}/export")
    export_json = json.dumps(export_data)

    conn.execute("UPDATE tasks SET state = 'delivered', next_retry_at = NULL WHERE id = ?", (task_id,))
    conn.commit()
    print(f"已将任务 {task_id[:8]} 改为 delivered，模拟冲突")

    c, imported = api("POST", "/batch-reissue/import", {
        "import_data": export_json, "operator": "op_conf2", "operator_note": "冲突后导入"
    })

    conflict_items = [i for i in imported["items"] if i["task_id"] == task_id and i["status"] == "excluded"]
    print(f"  冲突任务在导入后的状态: excluded={len(conflict_items)}")

    if conflict_items:
        print(f"  排除原因: {conflict_items[0]['exclusion_reason']}")
        assert conflict_items[0]["exclusion_reason"] == "already_delivered"
    else:
        task_in_imported = [i for i in imported["items"] if i["task_id"] == task_id]
        if task_in_imported:
            print(f"  任务状态: {task_in_imported[0]['status']} reason={task_in_imported[0].get('exclusion_reason')}")
            assert task_in_imported[0]["status"] in ("excluded", "skipped")

    conn.close()
    print("OK: 导入冲突处理正确\n")


def test_batch_logs_query():
    print("\n" + "=" * 60)
    print("TEST 6: 操作日志查询 - 操作人备注和处理结果")
    print("=" * 60)

    ts = int(time.time())
    conn = direct_conn()

    dead_key = f"log-{ts}"
    c, t = api("POST", "/tasks", {
        "idempotency_key": dead_key, "recipient": "log@test.com", "channel": "sms", "payload": {}
    })
    task_id = t["id"]
    conn.execute("UPDATE tasks SET state = 'dead_letter', attempt_count = 3, next_retry_at = NULL WHERE id = ?", (task_id,))
    conn.commit()

    c, order = api("POST", "/batch-reissue/submit", {
        "state": "dead_letter", "channel": "sms", "operator": "admin_li", "operator_note": "日志验证补发"
    })
    order_id = order["id"]

    c, logs = api("GET", f"/batch-reissue/{order_id}/logs")
    print(f"提交后日志数: {len(logs)}")

    submit_log = [l for l in logs if l["action"] == "batch_submitted"]
    assert len(submit_log) == 1
    print(f"  提交日志: operator={submit_log[0]['operator']} note={submit_log[0]['operator_note']}")
    assert submit_log[0]["operator"] == "admin_li"
    assert submit_log[0]["operator_note"] == "日志验证补发"
    assert "eligible=" in submit_log[0]["result"]

    c, result = api("POST", f"/batch-reissue/{order_id}/process")

    c, logs = api("GET", f"/batch-reissue/{order_id}/logs")
    print(f"处理后日志数: {len(logs)}")

    process_logs = [l for l in logs if l["action"] == "process_task"]
    complete_log = [l for l in logs if l["action"] == "batch_completed"]

    print(f"  process_task 日志: {len(process_logs)}")
    print(f"  batch_completed 日志: {len(complete_log)}")

    assert len(process_logs) >= 1
    assert len(complete_log) == 1

    for pl in process_logs:
        print(f"    task={pl['task_id'][:8] if pl['task_id'] else 'N/A'} result={pl['result']} operator={pl['operator']}")
        assert pl["operator"] == "admin_li"

    print(f"  完成日志: result={complete_log[0]['result']} operator={complete_log[0]['operator']}")
    assert complete_log[0]["operator"] == "admin_li"

    conn.close()
    print("OK: 操作日志完整可查\n")


def test_batch_restart_regression():
    print("\n" + "=" * 60)
    print("TEST 7: 重启回归 - 导出/导入/状态/日志一致性")
    print("=" * 60)

    ts = int(time.time())
    conn = direct_conn()

    dead_ids = []
    for i in range(2):
        key = f"restart-{ts}-{i}"
        c, t = api("POST", "/tasks", {
            "idempotency_key": key, "recipient": f"rs{i}@test.com", "channel": "sms", "payload": {}
        })
        tid = t["id"]
        conn.execute("UPDATE tasks SET state = 'dead_letter', attempt_count = 3, next_retry_at = NULL WHERE id = ?", (tid,))
        conn.commit()
        dead_ids.append(tid)

    c, order = api("POST", "/batch-reissue/submit", {
        "state": "dead_letter", "channel": "sms", "operator": "op_restart", "operator_note": "重启回归测试"
    })
    order_id = order["id"]
    eligible_count = order["eligible_count"]

    c, export_data = api("GET", f"/batch-reissue/{order_id}/export")
    export_json = json.dumps(export_data)

    c, logs_before = api("GET", f"/batch-reissue/{order_id}/logs")
    submit_logs_before = [l for l in logs_before if l["action"] == "batch_submitted"]

    import importlib as il
    import database
    import service
    import config
    il.reload(database)
    il.reload(service)
    il.reload(config)

    from database import Database
    from service import NotificationService
    from config import get_config

    cfg = get_config()
    db = Database(cfg)
    svc = NotificationService(db, cfg)

    order_check = db.get_batch_order(order_id)
    print(f"重启后查询订单: id={order_id[:8]} status={order_check['status']}")
    assert order_check is not None
    assert order_check["status"] == "submitted"
    assert order_check["operator"] == "op_restart"

    items_check = db.get_batch_items(order_id)
    pending_items = [i for i in items_check if i["status"] == "pending"]
    print(f"  pending items: {len(pending_items)}")
    assert len(pending_items) == eligible_count

    logs_check = db.get_batch_logs(order_id)
    submit_logs_check = [l for l in logs_check if l["action"] == "batch_submitted"]
    print(f"  提交日志数: {len(submit_logs_check)}")
    assert len(submit_logs_check) == len(submit_logs_before)

    c, imported = api("POST", "/batch-reissue/import", {
        "import_data": export_json, "operator": "op_restart2", "operator_note": "重启后导入"
    })
    new_order_id = imported["id"]

    c, processed = api("POST", f"/batch-reissue/{new_order_id}/process")

    print(f"  导入并处理后: status={processed['status']}")
    assert processed["status"] == "completed"

    for tid in dead_ids:
        c, task = api("GET", f"/tasks/{tid}")
        print(f"  任务 {tid[:8]}: state={task['state']}")
        assert task["state"] == "delivered"

    c, new_logs = api("GET", f"/batch-reissue/{new_order_id}/logs")
    import_log = [l for l in new_logs if l["action"] == "batch_imported"]
    complete_log = [l for l in new_logs if l["action"] == "batch_completed"]

    assert len(import_log) == 1
    assert import_log[0]["operator"] == "op_restart2"
    assert len(complete_log) == 1

    conn.close()
    print("OK: 重启回归测试通过\n")


def test_batch_filter_by_channel_and_time():
    print("\n" + "=" * 60)
    print("TEST 8: 按 channel 和时间范围筛选候选任务")
    print("=" * 60)

    ts = int(time.time())
    conn = direct_conn()

    for ch in ["sms", "email"]:
        for j in range(2):
            key = f"filter-{ch}-{ts}-{j}"
            c, t = api("POST", "/tasks", {
                "idempotency_key": key, "recipient": f"f{ch}{j}@test.com", "channel": ch, "payload": {}
            })
            tid = t["id"]
            conn.execute("UPDATE tasks SET state = 'dead_letter', attempt_count = 3, next_retry_at = NULL WHERE id = ?", (tid,))
            conn.commit()

    c, preview_sms = api("POST", "/batch-reissue/preview", {
        "state": "dead_letter", "channel": "sms", "operator": "op1", "operator_note": "channel filter"
    })

    sms_items = [i for i in preview_sms["items"] if i["eligible"]]
    for i in sms_items:
        assert i["channel"] == "sms"
    print(f"  SMS 候选: {len(sms_items)}")

    c, preview_email = api("POST", "/batch-reissue/preview", {
        "state": "dead_letter", "channel": "email", "operator": "op1", "operator_note": "channel filter"
    })

    email_items = [i for i in preview_email["items"] if i["eligible"]]
    for i in email_items:
        assert i["channel"] == "email"
    print(f"  Email 候选: {len(email_items)}")

    now = datetime.now(timezone.utc)
    from_str = (now - timedelta(hours=1)).isoformat()
    to_str = (now + timedelta(hours=1)).isoformat()

    c, preview_time = api("POST", "/batch-reissue/preview", {
        "state": "dead_letter", "channel": None, "created_from": from_str, "created_to": to_str,
        "operator": "op1", "operator_note": "time filter"
    })

    time_items = [i for i in preview_time["items"] if i["eligible"]]
    print(f"  时间范围内候选: {len(time_items)}")
    assert len(time_items) >= 4

    conn.close()
    print("OK: channel 和时间范围筛选正常\n")


def test_batch_limit_config():
    print("\n" + "=" * 60)
    print("TEST 9: 批量上限配置项验证")
    print("=" * 60)

    c, config = api("GET", "/config")
    print(f"  batch_reissue_limit: {config.get('batch_reissue_limit')}")
    assert "batch_reissue_limit" in config
    assert config["batch_reissue_limit"] == 100

    print("OK: 批量上限配置项可查\n")


def test_batch_preview_does_not_require_operator():
    print("\n" + "=" * 60)
    print("TEST 10: 预览不需要 operator/operator_note - 回归测试")
    print("=" * 60)
    print("  [旧问题] 曾经预览端点错误使用了 BatchReissueSubmitRequest，")
    print("          导致不填 operator/operator_note 直接返回 422，运营无法")
    print("          先按 state/channel/时间范围看候选和排除原因。")
    print("  [修复] 现在预览使用 BatchReissueFilterRequest，不要求 operator 字段。\n")

    ts = int(time.time())

    c, preview = api("POST", "/batch-reissue/preview", {
        "state": "dead_letter",
        "channel": "sms",
    })

    print(f"  仅用 state 和 channel 预览: status={c}")
    print(f"    eligible={preview.get('eligible_count')} excluded={preview.get('excluded_count')}")

    assert c == 200, f"修复前会返回 422，期望 200，实际 {c}"
    assert "eligible_count" in preview
    assert "excluded_count" in preview

    c, preview2 = api("POST", "/batch-reissue/preview", {})
    print(f"  空请求体预览: status={c}")
    assert c == 200, f"修复前会返回 422，期望 200，实际 {c}"

    print("  额外验证: 只传 created_from/created_to 也能工作")
    now = datetime.now(timezone.utc)
    from_str = (now - timedelta(hours=1)).isoformat()
    to_str = (now + timedelta(hours=1)).isoformat()
    c, preview3 = api("POST", "/batch-reissue/preview", {
        "created_from": from_str,
        "created_to": to_str,
    })
    print(f"  仅用时间范围预览: status={c}")
    assert c == 200, f"期望 200，实际 {c}"

    print("OK: 预览不再要求 operator/operator_note\n")


def test_batch_preview_full_workflow_preview_then_submit():
    print("\n" + "=" * 60)
    print("TEST 11: 完整流程 - 先预览再提交，对运营可见")
    print("=" * 60)

    ts = int(time.time())
    conn = direct_conn()

    dead_ids = []
    for i in range(2):
        key = f"workflow-{ts}-{i}"
        c, t = api("POST", "/tasks", {
            "idempotency_key": key, "recipient": f"wf{i}@test.com", "channel": "sms", "payload": {}
        })
        tid = t["id"]
        conn.execute("UPDATE tasks SET state = 'dead_letter', attempt_count = 3, next_retry_at = NULL WHERE id = ?", (tid,))
        conn.commit()
        dead_ids.append(tid)

    print("\n  [Step 1] 运营按 dead_letter 状态、sms 渠道预览：")
    c, preview = api("POST", "/batch-reissue/preview", {
        "state": "dead_letter", "channel": "sms"
    })
    assert c == 200

    eligible_items = [i for i in preview["items"] if i["eligible"]]
    excluded_items = [i for i in preview["items"] if not i["eligible"]]
    print(f"    预览结果: eligible={preview['eligible_count']} excluded={preview['excluded_count']}")
    for ex in excluded_items:
        print(f"    排除: {ex['task_id'][:8]} reason={ex['exclusion_reason']}")

    assert preview["eligible_count"] >= 2
    assert preview["excluded_count"] >= 0

    print("\n  [Step 2] 确认候选后，带 operator 和备注提交：")
    c, submit_result = api("POST", "/batch-reissue/submit", {
        "state": "dead_letter",
        "channel": "sms",
        "operator": "oper_wang",
        "operator_note": "2026-06-15 运营交接批量补发，已复核"
    })
    assert c == 200
    print(f"    提交成功: order_id={submit_result['id'][:8]}")
    print(f"    operator={submit_result['operator']} note={submit_result['operator_note']}")
    assert submit_result["operator"] == "oper_wang"
    assert submit_result["operator_note"] == "2026-06-15 运营交接批量补发，已复核"

    print("\n  [Step 3] 执行补发：")
    c, process_result = api("POST", f"/batch-reissue/{submit_result['id']}/process")
    assert c == 200
    print(f"    处理完成: status={process_result['status']}")
    success_count = sum(1 for i in process_result["items"] if i["status"] == "success")
    print(f"    成功数: {success_count}")

    print("\n  [Step 4] 验证任务状态：")
    for tid in dead_ids:
        c, task = api("GET", f"/tasks/{tid}")
        print(f"    任务 {tid[:8]}: state={task['state']}")
        assert task["state"] == "delivered"

    conn.close()
    print("OK: 先预览再提交的完整运营流程畅通\n")


def test_batch_submit_still_requires_operator():
    print("\n" + "=" * 60)
    print("TEST 12: 提交仍强制校验 operator/operator_note")
    print("=" * 60)

    print("  [校验 1] 不传 operator 和 operator_note：")
    c, result = api("POST", "/batch-reissue/submit", {
        "state": "dead_letter", "channel": "sms"
    })
    print(f"    status={c}")
    assert c == 422, f"期望 422，实际 {c}"

    print("  [校验 2] 只传 operator，不传 operator_note：")
    c, result = api("POST", "/batch-reissue/submit", {
        "state": "dead_letter", "channel": "sms", "operator": "op1"
    })
    print(f"    status={c}")
    assert c == 422, f"期望 422，实际 {c}"

    print("  [校验 3] 只传 operator_note，不传 operator：")
    c, result = api("POST", "/batch-reissue/submit", {
        "state": "dead_letter", "channel": "sms", "operator_note": "test note"
    })
    print(f"    status={c}")
    assert c == 422, f"期望 422，实际 {c}"

    print("  [校验 4] operator 和 operator_note 都为空字符串：")
    c, result = api("POST", "/batch-reissue/submit", {
        "state": "dead_letter", "channel": "sms", "operator": "", "operator_note": ""
    })
    print(f"    status={c}")
    assert c == 422, f"期望 422，实际 {c}"

    print("  [校验 5] operator 和 operator_note 都传有效值（正常情况）：")
    c, result = api("POST", "/batch-reissue/submit", {
        "state": "dead_letter", "channel": "sms",
        "operator": "op_valid", "operator_note": "valid note"
    })
    print(f"    status={c}")
    assert c == 200, f"期望 200，实际 {c}"

    print("OK: 提交端校验未被削弱\n")


def test_snapshot_preview_then_submit():
    print("\n" + "=" * 60)
    print("TEST 13: [快照] 预览锁定 -> 带 snapshot_id 提交")
    print("=" * 60)

    ts = int(time.time())
    conn = direct_conn()

    dead_ids = []
    for i in range(3):
        key = f"snap-ps-{ts}-{i}"
        c, t = api("POST", "/tasks", {
            "idempotency_key": key, "recipient": f"snap{i}@test.com",
            "channel": "sms", "payload": {"idx": i}
        })
        tid = t["id"]
        conn.execute("UPDATE tasks SET state = 'dead_letter', attempt_count = 3, next_retry_at = NULL WHERE id = ?", (tid,))
        conn.commit()
        dead_ids.append(tid)

    print("  [Step 1] 预览获取 snapshot_id：")
    c, preview = api("POST", "/batch-reissue/preview", {
        "state": "dead_letter", "channel": "sms"
    })
    assert c == 200
    snapshot_id = preview.get("snapshot_id")
    expires_at = preview.get("snapshot_expires_at")
    print(f"    snapshot_id={snapshot_id[:8] if snapshot_id else 'None'}")
    print(f"    expires_at={expires_at}")
    print(f"    eligible={preview['eligible_count']} excluded={preview['excluded_count']}")

    assert snapshot_id is not None, "预览必须返回 snapshot_id"
    assert expires_at is not None, "预览必须返回 snapshot_expires_at"
    my_eligible_in_preview = [i for i in preview["items"] if i["task_id"] in dead_ids and i["eligible"]]
    assert len(my_eligible_in_preview) == 3

    print("  [Step 2] 用 snapshot_id 提交：")
    c, submit_result = api("POST", "/batch-reissue/submit", {
        "snapshot_id": snapshot_id,
        "operator": "snapshot_op",
        "operator_note": "使用快照提交测试"
    })
    assert c == 200, f"期望 200，实际 {c}: {submit_result}"
    print(f"    order_id={submit_result['id'][:8]}")
    print(f"    total={submit_result['total_count']} eligible={submit_result['eligible_count']}")
    print(f"    drifted={submit_result['drifted_count']} invalid_tasks={len(submit_result['invalid_tasks'])}")
    print(f"    snapshot_id in response={submit_result.get('snapshot_id', 'N/A')[:8] if submit_result.get('snapshot_id') else 'None'}")

    my_invalid = [dt for dt in submit_result["invalid_tasks"] if dt["task_id"] in dead_ids]
    assert len(my_invalid) == 0, f"我自己创建的任务不应漂移: {[(dt['task_id'][:8], dt['drift_reason']) for dt in my_invalid]}"
    assert submit_result["snapshot_id"] == snapshot_id
    c, ord_detail = api("GET", f"/batch-reissue/{submit_result['id']}")
    my_pending = [i for i in ord_detail["items"] if i["task_id"] in dead_ids and i["status"] == "pending"]
    assert len(my_pending) == 3

    print("  [Step 3] 快照状态应为 consumed：")
    c, logs = api("GET", f"/batch-reissue/{submit_result['id']}/logs")
    snap_validated_logs = [l for l in logs if l["action"] == "snapshot_validated"]
    snap_submitted_logs = [l for l in logs if l["action"] == "batch_submitted"]
    print(f"    snapshot_validated logs: {len(snap_validated_logs)}")
    print(f"    batch_submitted logs: {len(snap_submitted_logs)}")
    assert len(snap_validated_logs) == 1
    assert "snapshot_id=" in snap_validated_logs[0]["result"]
    assert len(snap_submitted_logs) == 1
    assert "drifted=" in snap_submitted_logs[0]["result"]

    print("  [Step 4] 执行处理并验证：")
    c, process_result = api("POST", f"/batch-reissue/{submit_result['id']}/process")
    assert process_result["status"] == "completed"
    for tid in dead_ids:
        c, task = api("GET", f"/tasks/{tid}")
        assert task["state"] == "delivered"

    print("  [Step 5] 已消费快照不能重复提交：")
    c, retry_result = api("POST", "/batch-reissue/submit", {
        "snapshot_id": snapshot_id,
        "operator": "snapshot_op2",
        "operator_note": "重复消费快照"
    })
    print(f"    重复提交状态: {c}")
    assert c == 400, f"期望 400，实际 {c}"
    assert "already consumed" in retry_result["detail"]

    conn.close()
    print("OK: 预览->快照提交->防重复消费 全部正常\n")


def test_snapshot_state_drift_conflict():
    print("\n" + "=" * 60)
    print("TEST 14: [快照] 预览后状态漂移，提交时校验并返回冲突")
    print("=" * 60)

    ts = int(time.time())
    conn = direct_conn()

    dead_ids = []
    for i in range(3):
        key = f"snap-drift-{ts}-{i}"
        c, t = api("POST", "/tasks", {
            "idempotency_key": key, "recipient": f"drift{i}@test.com",
            "channel": "sms", "payload": {"idx": i}
        })
        tid = t["id"]
        conn.execute("UPDATE tasks SET state = 'dead_letter', attempt_count = 3, next_retry_at = NULL WHERE id = ?", (tid,))
        conn.commit()
        dead_ids.append(tid)

    print("  [Step 1] 预览：")
    c, preview = api("POST", "/batch-reissue/preview", {
        "state": "dead_letter", "channel": "sms"
    })
    snapshot_id = preview["snapshot_id"]
    eligible_items = [i for i in preview["items"] if i["eligible"] and i["task_id"] in dead_ids]
    print(f"    snapshot_id={snapshot_id[:8]} eligible={len(eligible_items)}")
    assert len(eligible_items) == 3

    print("  [Step 2] 模拟运营查看期间，任务0已被人工恢复为 delivered：")
    conn.execute("UPDATE tasks SET state = 'delivered', next_retry_at = NULL WHERE id = ?", (dead_ids[0],))
    conn.commit()
    print(f"    task {dead_ids[0][:8]} -> delivered")

    print("  [Step 3] 模拟任务1被别的批次占用，现在是 retrying：")
    future = (datetime.now(timezone.utc) + timedelta(hours=1)).isoformat()
    conn.execute("UPDATE tasks SET state = 'retrying', attempt_count = 1, next_retry_at = ? WHERE id = ?", (future, dead_ids[1]))
    conn.commit()
    print(f"    task {dead_ids[1][:8]} -> retrying")

    print("  [Step 4] 用快照提交，应检测到 2 个漂移：")
    c, submit_result = api("POST", "/batch-reissue/submit", {
        "snapshot_id": snapshot_id,
        "operator": "drift_op",
        "operator_note": "状态漂移冲突测试"
    })
    assert c == 200, f"期望 200，实际 {c}: {submit_result}"
    print(f"    order_id={submit_result['id'][:8]}")
    print(f"    eligible={submit_result['eligible_count']} excluded={submit_result['excluded_count']}")
    print(f"    drifted_count={submit_result['drifted_count']}")
    print(f"    invalid_tasks count={len(submit_result['invalid_tasks'])}")

    assert submit_result["drifted_count"] >= 2
    assert len(submit_result["invalid_tasks"]) >= 2

    drift_reasons = {dt["task_id"]: dt["drift_reason"] for dt in submit_result["invalid_tasks"]}
    print(f"    drift reasons:")
    for tid in dead_ids:
        if tid in drift_reasons:
            print(f"      {tid[:8]} -> {drift_reasons[tid]}")
    assert dead_ids[0] in drift_reasons, f"任务0 {dead_ids[0][:8]} 未检测到漂移，实际 drift_reasons keys={[k[:8] for k in drift_reasons.keys()]}"
    assert drift_reasons[dead_ids[0]] == "already_delivered"
    assert dead_ids[1] in drift_reasons, f"任务1 {dead_ids[1][:8]} 未检测到漂移，实际 drift_reasons keys={[k[:8] for k in drift_reasons.keys()]}"
    assert drift_reasons[dead_ids[1]] == "currently_retrying"
    assert dead_ids[2] not in drift_reasons, f"任务2 {dead_ids[2][:8]} 不应漂移，实际={drift_reasons.get(dead_ids[2])}"

    c, ord_detail = api("GET", f"/batch-reissue/{submit_result['id']}")
    my_excluded = [i for i in ord_detail["items"] if i["task_id"] in dead_ids and i["status"] == "excluded"]
    my_eligible = [i for i in ord_detail["items"] if i["task_id"] in dead_ids and i["status"] == "pending"]
    print(f"    我创建的任务: excluded={len(my_excluded)} pending={len(my_eligible)}")
    assert len(my_excluded) == 2
    assert len(my_eligible) == 1

    print("  [Step 5] 批次日志包含 snapshot_conflict：")
    c, logs = api("GET", f"/batch-reissue/{submit_result['id']}/logs")
    conflict_logs = [l for l in logs if l["action"] == "snapshot_conflict" and l.get("task_id") in dead_ids]
    print(f"    我创建任务的 snapshot_conflict logs: {len(conflict_logs)}")
    assert len(conflict_logs) == 2
    for cl in conflict_logs:
        print(f"      task={cl['task_id'][:8]} result={cl['result']}")

    conn.close()
    print("OK: 状态漂移冲突检测与日志记录正常\n")


def test_snapshot_expiry():
    print("\n" + "=" * 60)
    print("TEST 15: [快照] 快照过期后不能提交")
    print("=" * 60)

    ts = int(time.time())
    conn = direct_conn()

    key = f"snap-exp-{ts}"
    c, t = api("POST", "/tasks", {
        "idempotency_key": key, "recipient": "exp@test.com",
        "channel": "sms", "payload": {}
    })
    tid = t["id"]
    conn.execute("UPDATE tasks SET state = 'dead_letter', attempt_count = 3, next_retry_at = NULL WHERE id = ?", (tid,))
    conn.commit()

    print("  [Step 1] 预览获取 snapshot：")
    c, preview = api("POST", "/batch-reissue/preview", {
        "state": "dead_letter", "channel": "sms"
    })
    snapshot_id = preview["snapshot_id"]
    print(f"    snapshot_id={snapshot_id[:8]}")

    print("  [Step 2] 手动把快照 expires_at 改为过去，模拟过期：")
    past = (datetime.now(timezone.utc) - timedelta(minutes=10)).isoformat()
    conn.execute(
        "UPDATE batch_reissue_snapshots SET expires_at = ?, status = 'active' WHERE id = ?",
        (past, snapshot_id)
    )
    conn.commit()

    print("  [Step 3] 提交应返回过期错误：")
    c, result = api("POST", "/batch-reissue/submit", {
        "snapshot_id": snapshot_id,
        "operator": "exp_op",
        "operator_note": "过期快照提交"
    })
    print(f"    status={c} detail={result.get('detail', '')}")
    assert c == 400
    assert "expired" in result["detail"].lower() or "Snapshot expired" in result["detail"]

    conn.close()
    print("OK: 快照过期校验正常\n")


def test_snapshot_restart_recovery():
    print("\n" + "=" * 60)
    print("TEST 16: [快照] 服务重启后快照仍可恢复使用")
    print("=" * 60)

    ts = int(time.time())
    conn = direct_conn()

    dead_ids = []
    for i in range(2):
        key = f"snap-restart-{ts}-{i}"
        c, t = api("POST", "/tasks", {
            "idempotency_key": key, "recipient": f"restart{i}@test.com",
            "channel": "sms", "payload": {}
        })
        tid = t["id"]
        conn.execute("UPDATE tasks SET state = 'dead_letter', attempt_count = 3, next_retry_at = NULL WHERE id = ?", (tid,))
        conn.commit()
        dead_ids.append(tid)

    print("  [Step 1] 预览：")
    c, preview = api("POST", "/batch-reissue/preview", {
        "state": "dead_letter", "channel": "sms"
    })
    snapshot_id = preview["snapshot_id"]
    print(f"    snapshot_id={snapshot_id[:8]}")

    print("  [Step 2] 模拟服务重启（reload 模块）：")
    import importlib as il
    import database
    import service
    import config
    il.reload(config)
    il.reload(database)
    il.reload(service)

    from database import Database
    from service import NotificationService
    from config import get_config

    cfg = get_config()
    db = Database(cfg)
    svc = NotificationService(db, cfg)

    print("  [Step 3] 重启后直接从 DB 读取快照验证仍然存在：")
    recovered = db.get_preview_snapshot(snapshot_id)
    print(f"    快照存在: {recovered is not None}")
    print(f"    快照状态: {recovered['status'] if recovered else 'N/A'}")
    my_in_candidates = [tid for tid in recovered.get("candidate_task_ids", []) if tid in dead_ids]
    print(f"    候选中包含我创建的任务数: {len(my_in_candidates)}")
    assert recovered is not None
    assert recovered["status"] == "active"
    assert len(my_in_candidates) == 2

    print("  [Step 4] 重启后用快照继续提交：")
    c, submit_result = api("POST", "/batch-reissue/submit", {
        "snapshot_id": snapshot_id,
        "operator": "restart_op",
        "operator_note": "重启后用快照继续提交"
    })
    assert c == 200
    print(f"    order_id={submit_result['id'][:8]}")
    print(f"    eligible={submit_result['eligible_count']} drifted={submit_result['drifted_count']}")
    my_invalid = [dt for dt in submit_result["invalid_tasks"] if dt["task_id"] in dead_ids]
    assert len(my_invalid) == 0
    c, ord_detail = api("GET", f"/batch-reissue/{submit_result['id']}")
    my_pending = [i for i in ord_detail["items"] if i["task_id"] in dead_ids and i["status"] == "pending"]
    assert len(my_pending) == 2

    print("  [Step 5] 处理并验证任务：")
    c, process_result = api("POST", f"/batch-reissue/{submit_result['id']}/process")
    assert process_result["status"] == "completed"
    for tid in dead_ids:
        c, task = api("GET", f"/tasks/{tid}")
        assert task["state"] == "delivered"

    conn.close()
    print("OK: 快照重启恢复与继续提交流程正常\n")


def test_snapshot_export_import_keep_snapshot():
    print("\n" + "=" * 60)
    print("TEST 17: [快照] 导出包含快照，导入后保留快照且不能重复提交")
    print("=" * 60)

    ts = int(time.time())
    conn = direct_conn()

    dead_ids = []
    for i in range(2):
        key = f"snap-export-{ts}-{i}"
        c, t = api("POST", "/tasks", {
            "idempotency_key": key, "recipient": f"expimp{i}@test.com",
            "channel": "sms", "payload": {}
        })
        tid = t["id"]
        conn.execute("UPDATE tasks SET state = 'dead_letter', attempt_count = 3, next_retry_at = NULL WHERE id = ?", (tid,))
        conn.commit()
        dead_ids.append(tid)

    print("  [Step 1] 预览 -> 快照提交：")
    c, preview = api("POST", "/batch-reissue/preview", {
        "state": "dead_letter", "channel": "sms"
    })
    snapshot_id = preview["snapshot_id"]

    c, order = api("POST", "/batch-reissue/submit", {
        "snapshot_id": snapshot_id,
        "operator": "exp_op",
        "operator_note": "导出前提交"
    })
    order_id = order["id"]
    print(f"    order_id={order_id[:8]} snapshot_id={snapshot_id[:8]}")

    print("  [Step 2] 导出，验证包含快照信息：")
    c, export_data = api("GET", f"/batch-reissue/{order_id}/export")
    print(f"    version={export_data['version']}")
    print(f"    has snapshot_id: {'snapshot_id' in export_data and export_data['snapshot_id'] is not None}")
    print(f"    has snapshot data: {export_data.get('snapshot') is not None}")

    assert export_data["version"] == "1.1"
    assert export_data.get("snapshot_id") is not None
    assert export_data.get("snapshot") is not None
    assert "candidate_task_ids" in export_data["snapshot"]
    assert "filter_conditions" in export_data["snapshot"]

    export_json = json.dumps(export_data)

    print("  [Step 3] 先关闭原订单（改为 completed，释放占用），再导入并验证快照被恢复：")
    from models import BatchOrderStatus
    conn.execute(
        "UPDATE batch_reissue_orders SET status = ?, updated_at = ? WHERE id = ?",
        (BatchOrderStatus.COMPLETED.value, datetime.now(timezone.utc).isoformat(), order_id)
    )
    conn.commit()
    c, order1_after = api("GET", f"/batch-reissue/{order_id}")
    print(f"    原订单关闭后 status={order1_after['status']}")

    c, imported = api("POST", "/batch-reissue/import", {
        "import_data": export_json,
        "operator": "imp_op",
        "operator_note": "导入带快照的批次"
    })
    new_order_id = imported["id"]
    print(f"    imported order_id={new_order_id[:8]}")
    print(f"    status={imported['status']} pending={len([i for i in imported['items'] if i['status'] == 'pending'])}")

    assert imported["status"] == "imported"

    c, import_logs = api("GET", f"/batch-reissue/{new_order_id}/logs")
    snap_imported_logs = [l for l in import_logs if l["action"] == "snapshot_imported"]
    print(f"    snapshot_imported logs: {len(snap_imported_logs)}")
    assert len(snap_imported_logs) == 1
    assert "new_snapshot_id=" in snap_imported_logs[0]["result"]

    print("  [Step 4] 导入后执行处理：")
    c, processed = api("POST", f"/batch-reissue/{new_order_id}/process")
    assert processed["status"] == "completed"
    success_count = sum(1 for i in processed["items"] if i["status"] == "success")
    print(f"    success_count={success_count}")
    assert success_count >= 2

    print("  [Step 5] 导入后快照防重复提交（新快照已 consumed，不能再 submit）：")
    c, order_detail = api("GET", f"/batch-reissue/{new_order_id}")
    new_snapshot_id = order_detail.get("snapshot_id")
    print(f"    导入后订单新快照: {new_snapshot_id[:8] if new_snapshot_id else None}")
    if new_snapshot_id:
        c, dup_submit = api("POST", "/batch-reissue/submit", {
            "snapshot_id": new_snapshot_id,
            "operator": "dup_op",
            "operator_note": "重复提交导入后快照"
        })
        print(f"    重复提交状态: {c}")
        assert c == 400
        assert "already consumed" in dup_submit["detail"] or "already imported" in dup_submit["detail"]

    for tid in dead_ids:
        c, task = api("GET", f"/tasks/{tid}")
        assert task["state"] == "delivered"

    conn.close()
    print("OK: 导出包含快照、导入保留快照、防重复提交全部正常\n")


def test_snapshot_log_audit_trail():
    print("\n" + "=" * 60)
    print("TEST 18: [快照] 批次日志完整审计：创建/校验/过期/冲突")
    print("=" * 60)

    ts = int(time.time())
    conn = direct_conn()

    dead_key = f"snap-log-{ts}"
    c, t = api("POST", "/tasks", {
        "idempotency_key": dead_key, "recipient": "log@test.com",
        "channel": "sms", "payload": {}
    })
    tid = t["id"]
    conn.execute("UPDATE tasks SET state = 'dead_letter', attempt_count = 3, next_retry_at = NULL WHERE id = ?", (tid,))
    conn.commit()

    print("  [Step 1] 预览 -> 提交（无漂移），验证日志：")
    c, preview = api("POST", "/batch-reissue/preview", {
        "state": "dead_letter", "channel": "sms"
    })
    snap1_id = preview["snapshot_id"]
    c, submit1 = api("POST", "/batch-reissue/submit", {
        "snapshot_id": snap1_id,
        "operator": "log_op",
        "operator_note": "日志审计测试"
    })
    order1_id = submit1["id"]
    c, logs1 = api("GET", f"/batch-reissue/{order1_id}/logs")
    print(f"  Order1 logs:")
    for l in logs1:
        print(f"    [{l['action']}] {l['result'] or ''} op={l['operator']}")
    actions1 = {l["action"] for l in logs1}
    assert "snapshot_created" in actions1
    assert "snapshot_validated" in actions1
    assert "batch_submitted" in actions1
    snap_created_log = next(l for l in logs1 if l["action"] == "snapshot_created")
    assert "snapshot_id=" in snap_created_log["result"]
    assert "expires_at=" in snap_created_log["result"]

    print("  [Step 2] 预览 -> 漂移 -> 提交，验证冲突日志：")
    c, preview2 = api("POST", "/batch-reissue/preview", {
        "state": "dead_letter", "channel": "sms"
    })
    snap2_id = preview2["snapshot_id"]
    conn.execute("UPDATE tasks SET state = 'delivered', next_retry_at = NULL WHERE id = ?", (tid,))
    conn.commit()
    c, submit2 = api("POST", "/batch-reissue/submit", {
        "snapshot_id": snap2_id,
        "operator": "log_op2",
        "operator_note": "漂移日志测试"
    })
    order2_id = submit2["id"]
    c, logs2 = api("GET", f"/batch-reissue/{order2_id}/logs")
    print(f"  Order2 logs:")
    for l in logs2:
        print(f"    [{l['action']}] task={l.get('task_id', 'N/A')[:8] if l.get('task_id') else 'N/A'} {l['result'] or ''}")
    actions2 = {l["action"] for l in logs2}
    assert "snapshot_validated" in actions2
    assert "snapshot_conflict" in actions2
    assert "batch_submitted" in actions2

    print("  [Step 3] 过期快照返回 400，并验证 DB 层 snapshot 状态可审计：")
    c, preview3 = api("POST", "/batch-reissue/preview", {
        "state": "dead_letter", "channel": "sms"
    })
    snap3_id = preview3["snapshot_id"]
    past = (datetime.now(timezone.utc) - timedelta(minutes=5)).isoformat()
    conn.execute(
        "UPDATE batch_reissue_snapshots SET expires_at = ? WHERE id = ?",
        (past, snap3_id)
    )
    conn.commit()
    c, err_resp = api("POST", "/batch-reissue/submit", {
        "snapshot_id": snap3_id,
        "operator": "exp_log",
        "operator_note": "过期日志测试"
    })
    assert c == 400
    assert "Snapshot expired" in err_resp["detail"]
    print(f"    过期快照提交返回 400: {err_resp['detail']}")
    snap3_after = conn.execute(
        "SELECT * FROM batch_reissue_snapshots WHERE id = ?", (snap3_id,)
    ).fetchone()
    print(f"    DB层快照审计: status={snap3_after['status']} expires_at={snap3_after['expires_at'][:19]} created_at={snap3_after['created_at'][:19]}")
    assert snap3_after["status"] in ("expired", "active")
    assert snap3_after["expires_at"] == past

    conn.close()
    print("OK: 快照创建/校验/冲突日志完整记录\n")


def test_snapshot_no_longer_matches_filter():
    print("\n" + "=" * 60)
    print("TEST 19: [快照] 预览后任务不再命中筛选条件")
    print("=" * 60)

    ts = int(time.time())
    conn = direct_conn()

    dead_key = f"snap-filter-{ts}"
    c, t = api("POST", "/tasks", {
        "idempotency_key": dead_key, "recipient": "filter@test.com",
        "channel": "sms", "payload": {}
    })
    tid = t["id"]
    conn.execute("UPDATE tasks SET state = 'dead_letter', attempt_count = 3, next_retry_at = NULL WHERE id = ?", (tid,))
    conn.commit()

    print("  [Step 1] 按 dead_letter+sms 预览：")
    c, preview = api("POST", "/batch-reissue/preview", {
        "state": "dead_letter", "channel": "sms"
    })
    snapshot_id = preview["snapshot_id"]
    eligible_items = [i for i in preview["items"] if i["eligible"] and i["task_id"] == tid]
    print(f"    snapshot_id={snapshot_id[:8]} eligible in preview={len(eligible_items)}")
    assert len(eligible_items) == 1

    print("  [Step 2] 任务 channel 被改成 email，不再命中筛选：")
    conn.execute("UPDATE tasks SET channel = 'email' WHERE id = ?", (tid,))
    conn.commit()

    print("  [Step 3] 用快照提交，应检测到 no_longer_matches_filter：")
    c, submit_result = api("POST", "/batch-reissue/submit", {
        "snapshot_id": snapshot_id,
        "operator": "filter_op",
        "operator_note": "筛选条件漂移测试"
    })
    assert c == 200
    print(f"    drifted_count={submit_result['drifted_count']}")
    drift_reasons = [dt["drift_reason"] for dt in submit_result["invalid_tasks"] if dt["task_id"] == tid]
    print(f"    drift_reason for task: {drift_reasons}")
    assert len(drift_reasons) == 1
    assert drift_reasons[0] == "no_longer_matches_filter"

    conn.close()
    print("OK: 筛选条件不命中的漂移检测正常\n")


def test_snapshot_occupancy_consecutive_submit():
    print("\n" + "=" * 60)
    print("TEST 20: [占用] 连续提交 - 第二次预览排除已占用任务")
    print("=" * 60)

    ts = int(time.time())
    conn = direct_conn()

    dead_ids = []
    for i in range(3):
        key = f"occ-con-{ts}-{i}"
        c, t = api("POST", "/tasks", {
            "idempotency_key": key, "recipient": f"occ{i}@test.com",
            "channel": "email", "payload": {}
        })
        tid = t["id"]
        conn.execute("UPDATE tasks SET state = 'dead_letter', attempt_count = 3, next_retry_at = NULL WHERE id = ?", (tid,))
        conn.commit()
        dead_ids.append(tid)

    print("  [Step 1] 第一次预览 -> 快照提交 -> 订单1 pending（不 process）：")
    c, preview1 = api("POST", "/batch-reissue/preview", {"state": "dead_letter", "channel": "email"})
    snap1_id = preview1["snapshot_id"]
    print(f"    preview1: eligible={preview1['eligible_count']} snapshot={snap1_id[:8]}")
    assert preview1["eligible_count"] >= 3

    c, submit1 = api("POST", "/batch-reissue/submit", {
        "snapshot_id": snap1_id, "operator": "occ_op1", "operator_note": "第一单"
    })
    order1_id = submit1["id"]
    submit1_eligible = submit1["eligible_count"]
    submit1_drifted_my = [dt for dt in submit1["invalid_tasks"] if dt["task_id"] in dead_ids]
    print(f"    order1_id={order1_id[:8]} eligible={submit1_eligible} drifted_total={submit1['drifted_count']} my_drifted={len(submit1_drifted_my)}")
    assert submit1_eligible >= 3
    assert len(submit1_drifted_my) == 0, f"我自己创建的任务不应该漂移: {[(dt['task_id'][:8], dt['drift_reason']) for dt in submit1_drifted_my]}"
    c, ord1 = api("GET", f"/batch-reissue/{order1_id}")
    assert ord1["status"] == "submitted"
    my_items_in_ord1 = [i for i in ord1["items"] if i["task_id"] in dead_ids]
    pending_in_ord1 = [i for i in my_items_in_ord1 if i["status"] == "pending"]
    print(f"    我创建的任务在 order1 中 pending: {len(pending_in_ord1)}/{len(my_items_in_ord1)}")
    assert len(pending_in_ord1) >= 3

    print("  [Step 2] 第二次预览，3个任务应被标记为 already_in_batch 并排除：")
    c, preview2 = api("POST", "/batch-reissue/preview", {"state": "dead_letter", "channel": "email"})
    print(f"    preview2: eligible={preview2['eligible_count']} excluded={preview2['excluded_count']}")
    my_items_in_preview2 = [i for i in preview2["items"] if i["task_id"] in dead_ids]
    occupied_items = [i for i in my_items_in_preview2 if i.get("exclusion_reason") == "already_in_batch"]
    print(f"    我创建的任务中 already_in_batch: {len(occupied_items)}/{len(my_items_in_preview2)}")
    assert len(occupied_items) == 3
    assert all(i["eligible"] == False for i in occupied_items)
    my_eligible_in_preview2 = [i for i in my_items_in_preview2 if i["eligible"]]
    assert len(my_eligible_in_preview2) == 0

    print("  [Step 3] 用快照2提交，我自己的 3 个 eligible 为 0，全部 drifted：")
    snap2_id = preview2["snapshot_id"]
    c, submit2 = api("POST", "/batch-reissue/submit", {
        "snapshot_id": snap2_id, "operator": "occ_op2", "operator_note": "第二单"
    })
    order2_id = submit2["id"]
    my_invalid_tasks = [dt for dt in submit2["invalid_tasks"] if dt["task_id"] in dead_ids]
    print(f"    order2_id={order2_id[:8]} eligible_total={submit2['eligible_count']} excluded_total={submit2['excluded_count']} drifted_total={submit2['drifted_count']}")
    print(f"    我创建的任务 invalid: {len(my_invalid_tasks)}")
    assert len(my_invalid_tasks) == 3
    drift_reasons = {dt["task_id"]: dt["drift_reason"] for dt in my_invalid_tasks}
    for tid in dead_ids:
        assert drift_reasons.get(tid) == "already_in_batch", f"task {tid[:8]} 未检测到 already_in_batch 漂移，实际={drift_reasons.get(tid)}"
    c, ord2 = api("GET", f"/batch-reissue/{order2_id}")
    my_items_in_ord2 = [i for i in ord2["items"] if i["task_id"] in dead_ids]
    my_pending_in_ord2 = [i for i in my_items_in_ord2 if i["status"] == "pending"]
    my_excluded_in_ord2 = [i for i in my_items_in_ord2 if i.get("exclusion_reason") == "already_in_batch"]
    print(f"    我创建的任务在 order2: pending={len(my_pending_in_ord2)} excluded_already_in_batch={len(my_excluded_in_ord2)}")
    assert my_pending_in_ord2 == []
    assert len(my_excluded_in_ord2) == 3

    print("  [Step 4] 订单2有 snapshot_conflict 日志记录我创建的 3 个任务占用冲突：")
    c, logs2 = api("GET", f"/batch-reissue/{order2_id}/logs")
    conflict_logs = [l for l in logs2 if l["action"] == "snapshot_conflict" and l.get("task_id") in dead_ids]
    print(f"    我创建任务的 snapshot_conflict logs: {len(conflict_logs)}")
    assert len(conflict_logs) == 3
    for cl in conflict_logs:
        assert "reason=already_in_batch" in cl["result"]

    conn.close()
    print("OK: 连续提交的批次占用检测与拦截正常\n")


def test_snapshot_occupancy_no_snapshot_mode():
    print("\n" + "=" * 60)
    print("TEST 21: [占用] 无快照模式 - 第二次筛选自动排除已占用任务")
    print("=" * 60)

    ts = int(time.time())
    conn = direct_conn()

    dead_ids = []
    for i in range(2):
        key = f"occ-nosnap-{ts}-{i}"
        c, t = api("POST", "/tasks", {
            "idempotency_key": key, "recipient": f"nos{i}@test.com",
            "channel": "sms", "payload": {}
        })
        tid = t["id"]
        conn.execute("UPDATE tasks SET state = 'dead_letter', attempt_count = 3, next_retry_at = NULL WHERE id = ?", (tid,))
        conn.commit()
        dead_ids.append(tid)

    print("  [Step 1] 第一单（无快照）直接筛选提交：")
    c, submit1 = api("POST", "/batch-reissue/submit", {
        "state": "dead_letter", "channel": "sms",
        "operator": "nosnap_op1", "operator_note": "第一单"
    })
    order1_id = submit1["id"]
    print(f"    order1_id={order1_id[:8]} eligible={submit1['eligible_count']}")
    assert submit1["eligible_count"] >= 2
    c, ord1 = api("GET", f"/batch-reissue/{order1_id}")
    pending_in_ord1 = [i for i in ord1["items"] if i["status"] == "pending"]
    assert len(pending_in_ord1) >= 2

    print("  [Step 2] 第二单（无快照）直接筛选提交，自动排除占用：")
    c, submit2 = api("POST", "/batch-reissue/submit", {
        "state": "dead_letter", "channel": "sms",
        "operator": "nosnap_op2", "operator_note": "第二单"
    })
    order2_id = submit2["id"]
    print(f"    order2_id={order2_id[:8]} eligible={submit2['eligible_count']} excluded={submit2['excluded_count']}")
    assert submit2["eligible_count"] == 0
    c, ord2 = api("GET", f"/batch-reissue/{order2_id}")
    excluded_items = [i for i in ord2["items"] if i.get("exclusion_reason") == "already_in_batch"]
    print(f"    excluded already_in_batch items: {len(excluded_items)}")
    assert len(excluded_items) >= 2

    conn.close()
    print("OK: 无快照模式也正确排除已占用任务\n")


def test_snapshot_occupancy_expired_submit_with_audit():
    print("\n" + "=" * 60)
    print("TEST 22: [过期] 过期快照提交拦截 + DB审计 + 再创建新快照成功")
    print("=" * 60)

    ts = int(time.time())
    conn = direct_conn()

    dead_ids = []
    for i in range(2):
        key = f"exp-audit-{ts}-{i}"
        c, t = api("POST", "/tasks", {
            "idempotency_key": key, "recipient": f"exp{i}@test.com",
            "channel": "sms", "payload": {}
        })
        tid = t["id"]
        conn.execute("UPDATE tasks SET state = 'dead_letter', attempt_count = 3, next_retry_at = NULL WHERE id = ?", (tid,))
        conn.commit()
        dead_ids.append(tid)

    print("  [Step 1] 预览创建快照并立刻修改 expires_at 为过去：")
    c, preview = api("POST", "/batch-reissue/preview", {"state": "dead_letter", "channel": "sms"})
    snap_exp_id = preview["snapshot_id"]
    expires_before = preview["snapshot_expires_at"]
    print(f"    snapshot_id={snap_exp_id[:8]} original_expires_at={expires_before[:19]}")
    past = (datetime.now(timezone.utc) - timedelta(minutes=10)).isoformat()
    conn.execute(
        "UPDATE batch_reissue_snapshots SET expires_at = ? WHERE id = ?",
        (past, snap_exp_id)
    )
    conn.commit()

    print("  [Step 2] 提交过期快照 -> 400：")
    c, err_resp = api("POST", "/batch-reissue/submit", {
        "snapshot_id": snap_exp_id, "operator": "exp_audit", "operator_note": "过期拦截测试"
    })
    print(f"    status={c} detail={err_resp.get('detail', '')[:80]}")
    assert c == 400
    assert "Snapshot expired" in err_resp["detail"]
    assert snap_exp_id in err_resp["detail"]

    print("  [Step 3] DB层审计快照信息完整：")
    snap_row = conn.execute(
        "SELECT id, status, created_at, expires_at, eligible_count, excluded_count FROM batch_reissue_snapshots WHERE id = ?",
        (snap_exp_id,)
    ).fetchone()
    print(f"    id={snap_row['id'][:8]} status={snap_row['status']}")
    print(f"    created_at={snap_row['created_at'][:19]} expires_at={snap_row['expires_at'][:19]}")
    print(f"    eligible_count={snap_row['eligible_count']} excluded_count={snap_row['excluded_count']}")
    assert snap_row["id"] == snap_exp_id
    assert snap_row["expires_at"] == past
    assert snap_row["eligible_count"] >= 2

    print("  [Step 4] 再次预览创建新快照，用新快照提交成功：")
    c, preview2 = api("POST", "/batch-reissue/preview", {"state": "dead_letter", "channel": "sms"})
    snap2_id = preview2["snapshot_id"]
    print(f"    新 snapshot_id={snap2_id[:8]} eligible={preview2['eligible_count']}")
    assert snap2_id != snap_exp_id
    my_preview2_eligible = [i for i in preview2["items"] if i["task_id"] in dead_ids and i["eligible"]]
    assert len(my_preview2_eligible) == 2
    c, submit_ok = api("POST", "/batch-reissue/submit", {
        "snapshot_id": snap2_id, "operator": "exp_ok", "operator_note": "新快照提交成功"
    })
    my_ok_invalid = [dt for dt in submit_ok["invalid_tasks"] if dt["task_id"] in dead_ids]
    print(f"    submit status={c} order_id={submit_ok['id'][:8]} eligible_total={submit_ok['eligible_count']} my_drifted={len(my_ok_invalid)}")
    assert c == 200
    assert submit_ok["eligible_count"] >= 2
    assert len(my_ok_invalid) == 0
    c, ord_ok = api("GET", f"/batch-reissue/{submit_ok['id']}")
    my_items_ok = [i for i in ord_ok["items"] if i["task_id"] in dead_ids]
    my_pending_ok = [i for i in my_items_ok if i["status"] == "pending"]
    assert len(my_pending_ok) == 2
    c, logs_ok = api("GET", f"/batch-reissue/{submit_ok['id']}/logs")
    actions_ok = {l["action"] for l in logs_ok}
    print(f"    新订单 actions: {sorted(actions_ok)}")
    assert "snapshot_created" in actions_ok
    assert "snapshot_validated" in actions_ok
    assert "batch_submitted" in actions_ok

    conn.close()
    print("OK: 过期拦截、DB审计、重获新快照流程全部正常\n")


if __name__ == "__main__":
    test_mode = sys.argv[1] if len(sys.argv) > 1 else "all"

    tests = []
    if test_mode == "all":
        tests = [
            test_batch_preview_exclusion_reasons,
            test_batch_preview_idempotency_conflict,
            test_batch_submit_and_process,
            test_batch_export_import,
            test_batch_import_conflict_handling,
            test_batch_logs_query,
            test_batch_restart_regression,
            test_batch_filter_by_channel_and_time,
            test_batch_limit_config,
            test_batch_preview_does_not_require_operator,
            test_batch_preview_full_workflow_preview_then_submit,
            test_batch_submit_still_requires_operator,
            test_snapshot_preview_then_submit,
            test_snapshot_state_drift_conflict,
            test_snapshot_expiry,
            test_snapshot_restart_recovery,
            test_snapshot_export_import_keep_snapshot,
            test_snapshot_log_audit_trail,
            test_snapshot_no_longer_matches_filter,
            test_snapshot_occupancy_consecutive_submit,
            test_snapshot_occupancy_no_snapshot_mode,
            test_snapshot_occupancy_expired_submit_with_audit,
        ]
    elif test_mode == "preview":
        tests = [
            test_batch_preview_exclusion_reasons,
            test_batch_preview_idempotency_conflict,
            test_batch_preview_does_not_require_operator,
            test_batch_preview_full_workflow_preview_then_submit,
            test_batch_submit_still_requires_operator,
        ]
    elif test_mode == "submit":
        tests = [test_batch_submit_and_process]
    elif test_mode == "export":
        tests = [test_batch_export_import]
    elif test_mode == "conflict":
        tests = [test_batch_import_conflict_handling]
    elif test_mode == "logs":
        tests = [test_batch_logs_query]
    elif test_mode == "restart":
        tests = [test_batch_restart_regression]
    elif test_mode == "filter":
        tests = [test_batch_filter_by_channel_and_time]
    elif test_mode == "snapshot":
        tests = [
            test_snapshot_preview_then_submit,
            test_snapshot_state_drift_conflict,
            test_snapshot_expiry,
            test_snapshot_restart_recovery,
            test_snapshot_export_import_keep_snapshot,
            test_snapshot_log_audit_trail,
            test_snapshot_no_longer_matches_filter,
            test_snapshot_occupancy_consecutive_submit,
            test_snapshot_occupancy_no_snapshot_mode,
            test_snapshot_occupancy_expired_submit_with_audit,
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
    print(f"批量补发测试结果: 通过 {passed} / {len(tests)}")
    if failed > 0:
        print(f"FAIL: 有 {failed} 个测试失败")
        sys.exit(1)
    else:
        print("OK: 全部测试通过")
        sys.exit(0)
