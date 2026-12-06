"""停机演练自测：正常停机、失联超时、存储超时、断电拒收、迟到回执不改判、卷落盘。

运行：
    /tmp/drill-venv/bin/python -m pytest tests/ -v
或在装好开发依赖的环境：
    python -m pytest tests/ -v
"""

from __future__ import annotations

import asyncio
import json

import pytest


async def _create_and_run(client, config: dict, logs: dict[str, list[tuple[str, str]]]):
    """创建演练 -> 提交日志 -> 触发断电，返回 drill_id。"""
    resp = await client.post("/api/drills", json=config)
    assert resp.status_code == 200, resp.text
    drill_id = resp.json()["id"]
    for host_id, entries in logs.items():
        for level, message in entries:
            r = await client.post(
                f"/api/drills/{drill_id}/hosts/{host_id}/logs",
                json={"message": message, "level": level},
            )
            assert r.status_code == 202, r.text
    r = await client.post(f"/api/drills/{drill_id}/power-outage")
    assert r.status_code == 200, r.text
    return drill_id


async def _wait_terminal(client, drill_id: str, timeout: float = 12.0) -> dict:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    last = None
    while loop.time() < deadline:
        r = await client.get(f"/api/drills/{drill_id}")
        assert r.status_code == 200
        last = r.json()
        if last["terminal"]:
            return last
        await asyncio.sleep(0.02)
    raise AssertionError(f"演练 {drill_id} 在 {timeout}s 内未终态，最后状态: {json.dumps(last, ensure_ascii=False)[:800]}")


async def _wait_late_receipts(client, drill_id: str, count: int = 1, timeout: float = 6.0) -> dict:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    last = None
    while loop.time() < deadline:
        r = await client.get(f"/api/drills/{drill_id}")
        last = r.json()
        if len(last["late_receipts"]) >= count:
            return last
        await asyncio.sleep(0.05)
    raise AssertionError(f"等待迟到回执超时，最后: {json.dumps(last, ensure_ascii=False)[:800]}")


NORMAL_CONFIG = {
    "flush_delay_seconds": 0.05,
    "shutdown_ack_delay_seconds": 0.15,
    "storage_ack_delay_seconds": 0.15,
    "ups_remaining_seconds": 10.0,
    "late_ack_delay_seconds": 0.2,
    "hosts": {},
}
NORMAL_LOGS = {
    "h1": [("INFO", "正常-主机1-日志1"), ("WARN", "正常-主机1-日志2")],
    "h2": [("ERROR", "正常-主机2-日志1")],
}


async def test_normal_shutdown_success_and_volume_persistence(env):
    """场景一：正常停机 —— 全部落盘、双主机确认、存储确认、判成功，卷上有真实 JSONL。"""
    client = env["client"]
    volume = env["volume"]
    drill_id = await _create_and_run(client, NORMAL_CONFIG, NORMAL_LOGS)
    d = await _wait_terminal(client, drill_id)

    assert d["phase"] == "succeeded", json.dumps(d["events"], ensure_ascii=False, indent=2)
    assert d["failure_reason"] is None
    assert d["unconfirmed_devices"] == []
    assert d["late_receipts"] == []
    assert d["hosts"]["h1"]["phase"] == "confirmed"
    assert d["hosts"]["h2"]["phase"] == "confirmed"
    assert d["storage"]["phase"] == "confirmed"
    # 成功必须发生在 UPS 时限内，且剩余为正
    assert d["ups"]["remaining_seconds"] > 0

    # 事件顺序关键闸门：存储指令晚于 h1/h2 确认
    types = [e["type"] for e in d["events"]]
    assert types.index("host_confirmed") < types.index("storage_shutdown_command")
    assert types.count("host_confirmed") == 2
    assert types[-1] == "drill_succeeded"

    # 每条日志都标记已落盘且带卷内相对路径
    for hid, entries in NORMAL_LOGS.items():
        host = d["hosts"][hid]
        assert host["persisted_log_count"] == len(entries)
        assert all(r["persisted"] and r["volume_path"] for r in host["logs"])

    # API 回读共享卷：内容与提交一致
    r = await client.get(f"/api/drills/{drill_id}/volume/logs")
    assert r.status_code == 200
    vd = r.json()
    assert vd["record_count"] == 3
    by_host = {f["host_id"]: f for f in vd["files"]}
    assert set(by_host) == {"h1", "h2"}
    h1_messages = [rec["message"] for rec in by_host["h1"]["records"]]
    assert h1_messages == ["正常-主机1-日志1", "正常-主机1-日志2"]  # 顺序保留
    assert all(rec["schema"] == "shutdown-drill/log-record/v1" for f in vd["files"] for rec in f["records"])

    # 磁盘上确实存在文件（不是只存在于 API 内存）
    jsonl = volume.root / "drills" / drill_id / "h1.jsonl"
    assert jsonl.is_file()
    lines = jsonl.read_text(encoding="utf-8").strip().splitlines()
    assert len(lines) == 2
    assert json.loads(lines[0])["message"] == "正常-主机1-日志1"

    # 卷文件列表接口
    r = await client.get("/api/volume/files")
    paths = {f["path"] for f in r.json()["files"]}
    assert f"drills/{drill_id}/h1.jsonl" in paths
    assert f"drills/{drill_id}/h2.jsonl" in paths


async def test_lost_contact_timeout_lists_h2_and_storage_and_late_ack_ignored(env):
    """场景二：失联超时 —— h2 无回执、h1 照常收尾；存储指令不下发；
    UPS 耗尽判失败并列出 h2+storage；h2 迟到回执只记录不改判。"""
    client = env["client"]
    config = {
        "flush_delay_seconds": 0.03,
        "shutdown_ack_delay_seconds": 0.1,
        "storage_ack_delay_seconds": 0.1,
        "ups_remaining_seconds": 1.0,
        "late_ack_delay_seconds": 0.3,
        "hosts": {"h2": {"unreachable": True}},
    }
    logs = {
        "h1": [("INFO", "失联-主机1-照常收尾")],
        "h2": [("INFO", "失联-主机2-日志仍落盘")],
    }
    drill_id = await _create_and_run(client, config, logs)
    d = await _wait_terminal(client, drill_id, timeout=8)

    assert d["phase"] == "failed"
    assert d["failure_reason"] == "ups_exhausted"
    unconf = {u["device_id"]: u for u in d["unconfirmed_devices"]}
    assert set(unconf) == {"h2", "storage"}
    assert unconf["h2"]["kind"] == "log_host"
    assert "失联" in unconf["h2"]["detail"]
    # 存储因为闸门未满足，根本没收到指令
    assert d["storage"]["phase"] == "idle"
    assert unconf["storage"]["state"] == "idle"
    assert "未下发" in unconf["storage"]["detail"]

    # 另一台主机照常收尾并确认，其日志与失联主机的日志都已落盘
    assert d["hosts"]["h1"]["phase"] == "confirmed"
    assert d["hosts"]["h1"]["persisted_log_count"] == 1
    assert d["hosts"]["h2"]["phase"] != "confirmed"
    assert d["hosts"]["h2"]["persisted_log_count"] == 1

    types = [e["type"] for e in d["events"]]
    assert "storage_shutdown_command" not in types  # 闸门未开
    assert "host_unreachable" in types
    assert types[-1] == "drill_failed"

    # 卷上两台主机的日志都在（失联不影响已受理日志的落盘模拟）
    r = await client.get(f"/api/drills/{drill_id}/volume/logs")
    vd = r.json()
    assert vd["record_count"] == 2

    # 等待终判后的迟到回执
    d2 = await _wait_late_receipts(client, drill_id, count=1, timeout=5)
    assert len(d2["late_receipts"]) >= 1
    receipt = d2["late_receipts"][0]
    assert receipt["device_id"] == "h2"
    assert receipt["verdict_at_receipt"] == "failed"
    # 不改判：阶段仍 failed，h2 仍未确认，未确认清单不变
    assert d2["phase"] == "failed"
    assert d2["hosts"]["h2"]["phase"] != "confirmed"
    assert {u["device_id"] for u in d2["unconfirmed_devices"]} == {"h2", "storage"}
    late_events = [e for e in d2["events"] if e["type"] == "late_ack_ignored"]
    assert late_events and "不改判" in late_events[-1]["message"]

    # 终态后再触发断电 / 再提交日志都被拒绝
    r = await client.post(f"/api/drills/{drill_id}/power-outage")
    assert r.status_code == 409
    r = await client.post(
        f"/api/drills/{drill_id}/hosts/h1/logs", json={"message": "终态后日志"}
    )
    assert r.status_code == 409
    assert r.json()["error"]["code"] == "LOG_REJECTED_POWER_LOST"


async def test_storage_timeout_only_storage_unconfirmed(env):
    """附加场景：双主机快速确认，存储回执慢于 UPS —— 未确认设备只有 storage。"""
    client = env["client"]
    config = {
        "flush_delay_seconds": 0.02,
        "shutdown_ack_delay_seconds": 0.05,
        "storage_ack_delay_seconds": 2.0,
        "ups_remaining_seconds": 0.6,
        "late_ack_delay_seconds": 0.2,
        "hosts": {},
    }
    drill_id = await _create_and_run(
        client, config, {"h1": [("INFO", "存储超时-h1")], "h2": [("INFO", "存储超时-h2")]}
    )
    d = await _wait_terminal(client, drill_id, timeout=8)
    assert d["phase"] == "failed"
    assert {u["device_id"] for u in d["unconfirmed_devices"]} == {"storage"}
    assert d["hosts"]["h1"]["phase"] == "confirmed"
    assert d["hosts"]["h2"]["phase"] == "confirmed"
    assert d["storage"]["phase"] == "commanded"  # 指令已发，只是回执超时

    # 存储的慢回执在终判后到达 -> 迟到记录，结论不变
    d2 = await _wait_late_receipts(client, drill_id, count=1, timeout=5)
    assert any(r["device_id"] == "storage" for r in d2["late_receipts"])
    assert d2["phase"] == "failed"
    assert d2["storage"]["phase"] != "confirmed"


async def test_logs_rejected_immediately_after_outage(env):
    """断电瞬间之后提交日志一律 409（即使演练尚未终态）。"""
    client = env["client"]
    r = await client.post("/api/drills", json={**NORMAL_CONFIG, "ups_remaining_seconds": 5.0})
    did = r.json()["id"]
    r = await client.post(f"/api/drills/{did}/power-outage")
    assert r.status_code == 200
    r = await client.post(
        f"/api/drills/{did}/hosts/h2/logs", json={"message": "断电后立刻提交"}
    )
    assert r.status_code == 409
    assert r.json()["error"]["code"] == "LOG_REJECTED_POWER_LOST"
    d = await _wait_terminal(client, did)
    assert d["phase"] == "succeeded"


async def test_config_validation_and_unknown_host(env):
    client = env["client"]
    # UPS 必须为正
    r = await client.post("/api/drills", json={"ups_remaining_seconds": 0})
    assert r.status_code == 422
    # 未知主机覆盖
    r = await client.post("/api/drills", json={"hosts": {"h9": {"unreachable": True}}})
    assert r.status_code == 422
    # 不存在的演练
    r = await client.get("/api/drills/drill-nope")
    assert r.status_code == 404
    assert r.json()["error"]["code"] == "DRILL_NOT_FOUND"
    # 未知主机提交日志
    r = await client.post("/api/drills")
    did = r.json()["id"]
    r = await client.post(f"/api/drills/{did}/hosts/h9/logs", json={"message": "x"})
    assert r.status_code == 404
    assert r.json()["error"]["code"] == "UNKNOWN_HOST"
    # 断电后参数锁定
    await client.post(f"/api/drills/{did}/power-outage")
    r = await client.put(f"/api/drills/{did}/config", json={"ups_remaining_seconds": 99})
    assert r.status_code == 409
    assert r.json()["error"]["code"] == "CONFIG_LOCKED"


async def test_scenario_endpoints_and_health(env):
    client = env["client"]
    r = await client.get("/healthz")
    assert r.status_code == 200 and r.json()["status"] == "ok"
    r = await client.get("/api/scenarios")
    assert r.status_code == 200
    assert {"normal", "lost-contact", "storage-timeout"} <= set(r.json())
    r = await client.post("/api/scenarios/normal/run")
    assert r.status_code == 200
    did = r.json()["id"]
    d = await _wait_terminal(client, did, timeout=15)
    assert d["phase"] == "succeeded"
    r = await client.post("/api/scenarios/unknown/run")
    assert r.status_code == 404


async def test_dashboard_served(env):
    client = env["client"]
    r = await client.get("/")
    assert r.status_code == 200
    assert "UPS 停电停机演练" in r.text
