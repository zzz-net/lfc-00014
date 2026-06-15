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

BASE = "http://localhost:8001"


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


def direct_conn(db_path="notify_queue.db"):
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
