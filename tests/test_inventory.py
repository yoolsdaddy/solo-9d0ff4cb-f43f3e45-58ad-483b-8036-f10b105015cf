"""盘点 API 自测：受理凭证优先、凭证写失败拒收、卷上已有即落盘、
待落盘/未落盘判定、旧演练不可核对、重启后盘点、并发扫描不阻塞落盘。

运行：
    /tmp/drill-venv/bin/python -m pytest tests/test_inventory.py -v
"""

from __future__ import annotations

import asyncio
import json

import pytest

from app.engine import DrillManager
from app.receipts import ReceiptStore
from app.volume import VolumeStore


async def _create(client, **overrides) -> str:
    config = {
        "flush_delay_seconds": 0.05,
        "shutdown_ack_delay_seconds": 0.1,
        "storage_ack_delay_seconds": 0.1,
        "ups_remaining_seconds": 10.0,
        "late_ack_delay_seconds": 0.2,
        "hosts": {},
    }
    config.update(overrides)
    r = await client.post("/api/drills", json=config)
    assert r.status_code == 200, r.text
    return r.json()["id"]


async def _submit(client, did: str, host: str, message: str) -> None:
    r = await client.post(
        f"/api/drills/{did}/hosts/{host}/logs", json={"message": message, "level": "INFO"}
    )
    assert r.status_code == 202, r.text


async def _inventory(client, did: str) -> dict:
    r = await client.get(f"/api/drills/{did}/inventory")
    assert r.status_code == 200, r.text
    return r.json()


async def _wait_terminal(client, did: str, timeout: float = 12.0) -> dict:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while loop.time() < deadline:
        r = await client.get(f"/api/drills/{did}")
        assert r.status_code == 200
        if r.json()["terminal"]:
            return r.json()
        await asyncio.sleep(0.02)
    raise AssertionError("演练未进入终态")


def _receipt_file(env, did: str, host: str):
    return env["receipts"].root / did / f"{host}.jsonl"


# ---------------------------------------------------------------------------


async def test_receipt_written_before_202_and_separate_from_volume(env):
    """提交时先写独立持久目录的受理凭证，再返回 202；凭证与卷互不混放。"""
    client = env["client"]
    did = await _create(client)
    await _submit(client, did, "h1", "凭证优先-1")
    await _submit(client, did, "h1", "凭证优先-2")

    receipts = _receipt_file(env, did, "h1")
    assert receipts.is_file()
    lines = [json.loads(x) for x in receipts.read_text(encoding="utf-8").splitlines()]
    assert [r["seq"] for r in lines] == [1, 2]
    assert [r["message"] for r in lines] == ["凭证优先-1", "凭证优先-2"]
    assert all(r["schema"] == "shutdown-drill/accept-receipt/v1" for r in lines)
    # 凭证目录与共享卷目录不同，且此时卷上还没有这些日志（尚未断电收尾）
    assert env["receipts"].root != env["volume"].root
    assert not (env["volume"].root / "drills" / did / "h1.jsonl").exists()

    # 提交在内存中尚未落盘，但凭证已说明“已受理”
    d = (await client.get(f"/api/drills/{did}")).json()
    assert d["declared_accepted_log_count"] == 2
    assert d["hosts"]["h1"]["accepted_log_count"] == 2
    assert d["hosts"]["h1"]["persisted_log_count"] == 0


async def test_receipt_write_failure_rejects_log(env, monkeypatch):
    """凭证写入失败必须拒收：503、不返回 202、不分配序号、不进内存。"""
    client = env["client"]
    did = await _create(client)

    from app.receipts import ReceiptWriteError

    def boom(drill_id, receipt):
        raise ReceiptWriteError("模拟磁盘只读")

    monkeypatch.setattr(env["receipts"], "append_receipt", boom)

    r = await client.post(
        f"/api/drills/{did}/hosts/h2/logs", json={"message": "凭证写失败应拒收"}
    )
    assert r.status_code == 503
    assert r.json()["error"]["code"] == "RECEIPT_WRITE_FAILED"

    d = (await client.get(f"/api/drills/{did}")).json()
    assert d["hosts"]["h2"]["accepted_log_count"] == 0
    assert d["declared_accepted_log_count"] == 0
    assert any(e["type"] == "receipt_write_failed" for e in d["events"])
    # 拒收后卷上/凭证目录都没有这条日志
    assert not _receipt_file(env, did, "h2").exists()

    # 故障恢复后同一序号可以再次受理（未被占用）
    monkeypatch.undo()
    await _submit(client, did, "h2", "故障恢复后受理")
    lines = [
        json.loads(x)
        for x in _receipt_file(env, did, "h2").read_text(encoding="utf-8").splitlines()
    ]
    assert [r["seq"] for r in lines] == [1]


async def test_receipt_dir_must_differ_from_volume(tmp_path):
    """启动期强校验：凭证目录与共享卷不能是同一路径。"""
    volume = VolumeStore(tmp_path / "same")
    with pytest.raises(ValueError):
        ReceiptStore(tmp_path / "same", volume_root=volume.root)


async def test_inventory_after_success_all_consistent(env):
    """正常收尾完成后，全部凭证都能在卷上找到完整记录。"""
    client = env["client"]
    did = await _create(client)
    await _submit(client, did, "h1", "h1-1")
    await _submit(client, did, "h1", "h1-2")
    await _submit(client, did, "h2", "h2-1")
    await client.post(f"/api/drills/{did}/power-outage")
    await _wait_terminal(client, did)

    inv = await _inventory(client, did)
    assert inv["status"] == "reconciled"
    assert inv["unverifiable"] is False
    assert inv["receipt_count"] == 3
    assert inv["persisted_count"] == 3
    assert inv["pending_count"] == 0 == inv["not_persisted_count"]
    for host_id, entries in (("h1", 2), ("h2", 1)):
        report = inv["hosts"][host_id]
        assert report["receipt_count"] == entries
        assert report["persisted_count"] == entries
        assert all(e["status"] == "consistent" for e in report["entries"])
        assert all(e["on_volume"] and e["volume_path"] for e in report["entries"])


async def test_volume_record_counts_as_persisted_even_if_memory_never_registered(env):
    """卷上已有完整记录就算已落盘：即使内存还没登记（模拟重启前已写）。"""
    client = env["client"]
    did = await _create(client, flush_delay_seconds=0.0)
    await _submit(client, did, "h1", "落盘但内存未登记")
    await _submit(client, did, "h2", "另一台也落盘")

    # 直接写卷 + 凭证仍在，但内存不标记 persisted（模拟异常/重启边缘）
    await asyncio.to_thread(
        env["volume"].append_record,
        did,
        "h1",
        {
            "schema": "shutdown-drill/log-record/v1",
            "drill_id": did,
            "host_id": "h1",
            "seq": 1,
            "level": "INFO",
            "message": "落盘但内存未登记",
            "accepted_at": "x",
            "persisted_at": "x",
            "flush_delay_seconds": 0.0,
        },
    )
    inv = await _inventory(client, did)
    entry = inv["hosts"]["h1"]["entries"][0]
    assert entry["on_volume"] is True
    assert entry["status"] == "disk_confirmed"
    assert inv["persisted_count"] >= 1
    # 未落盘的 h2 在 ready 阶段标为待落盘
    assert inv["hosts"]["h2"]["entries"][0]["status"] == "pending"


async def test_inventory_during_outage_shows_pending_then_persisted(env):
    """收尾进行中盘点：缺记录标待落盘；下次查询补写后显示已落盘，且不误报未落盘。"""
    client = env["client"]
    did = await _create(
        client, flush_delay_seconds=0.4, ups_remaining_seconds=10.0
    )
    await _submit(client, did, "h1", "慢落盘-1")
    await _submit(client, did, "h2", "慢落盘-2")

    await client.post(f"/api/drills/{did}/power-outage")
    await asyncio.sleep(0.05)  # 两台主机都还在 sleeping flush_delay
    inv_mid = await _inventory(client, did)
    assert inv_mid["status"] == "in_progress"
    assert inv_mid["drain_stopped"] is False
    assert inv_mid["pending_count"] == 2
    assert inv_mid["not_persisted_count"] == 0
    assert {(p["host_id"], p["seq"]) for p in inv_mid["pending"]} == {("h1", 1), ("h2", 1)}
    assert all(e["status"] == "pending" for hid in ("h1", "h2") for e in inv_mid["hosts"][hid]["entries"])

    d = await _wait_terminal(client, did)
    inv_after = await _inventory(client, did)
    assert inv_after["status"] == "reconciled"
    assert inv_after["pending_count"] == 0
    assert inv_after["not_persisted_count"] == 0
    assert inv_after["persisted_count"] == 2
    assert all(
        e["status"] in ("consistent", "disk_confirmed")
        for hid in ("h1", "h2")
        for e in inv_after["hosts"][hid]["entries"]
    )
    assert d["phase"] == "succeeded"


async def test_restart_inventory_finds_missing_and_marks_not_persisted(tmp_path):
    """重启后盘点：内存丢失仍能核对；缺记录标未落盘，已落盘不误报。"""
    volume = VolumeStore(tmp_path / "shared")
    receipts = ReceiptStore(tmp_path / "receipts", volume_root=volume.root)
    manager = DrillManager(volume, receipts=receipts)
    from httpx import ASGITransport, AsyncClient

    from app.main import create_app

    app = create_app(manager=manager)
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://t") as client:
        did = await _create(client)
        await _submit(client, did, "h1", "重启前已落盘")
        await _submit(client, did, "h2", "重启前未落盘")
        # 只把 h1 记录写到卷上（模拟 h2 的收尾还没写到就重启）
        await asyncio.to_thread(
            volume.append_record,
            did,
            "h1",
            {
                "schema": "shutdown-drill/log-record/v1",
                "drill_id": did,
                "host_id": "h1",
                "seq": 1,
                "level": "INFO",
                "message": "重启前已落盘",
                "accepted_at": "x",
                "persisted_at": "x",
            },
        )
        await manager.aclose()

    # 新进程：全新的 managers，但共享卷与凭证目录仍在
    volume2 = VolumeStore(tmp_path / "shared")
    receipts2 = ReceiptStore(tmp_path / "receipts", volume_root=volume2.root)
    manager2 = DrillManager(volume2, receipts=receipts2)
    app2 = create_app(manager=manager2)
    async with AsyncClient(transport=ASGITransport(app=app2), base_url="http://t") as client2:
        inv = await _inventory(client2, did)
        assert inv["drill_in_memory"] is False
        assert inv["drill_phase"] == "unknown"
        assert inv["receipt_count"] == 2
        assert inv["persisted_count"] == 1
        assert inv["pending_count"] == 0
        assert inv["not_persisted_count"] == 1
        assert inv["not_persisted"] == [{"host_id": "h2", "seq": 1, "accepted_at": inv["not_persisted"][0]["accepted_at"]}]
        h1 = inv["hosts"]["h1"]["entries"][0]
        h2 = inv["hosts"]["h2"]["entries"][0]
        assert h1["status"] == "disk_confirmed" and h1["on_volume"]
        assert h2["status"] == "not_persisted" and not h2["on_volume"]
        await manager2.aclose()


async def test_inventory_stopped_drain_after_failure_marks_not_persisted(env, monkeypatch):
    """收尾已停止仍缺 → 未落盘。让写入共享卷直接失败，主机收尾协程随即结束。"""
    client = env["client"]
    did = await _create(client, flush_delay_seconds=0.2, ups_remaining_seconds=0.3)
    await _submit(client, did, "h1", "写卷失败-1")
    await _submit(client, did, "h1", "写卷失败-2")

    def fail_append(*args, **kwargs):
        raise OSError("模拟共享卷不可写")

    monkeypatch.setattr(env["volume"], "append_record", fail_append)
    await client.post(f"/api/drills/{did}/power-outage")

    d = await _wait_terminal(client, did, timeout=6)
    assert d["phase"] == "failed"
    # 等主机收尾协程异常退出（事件流已有 host_sequence_error）
    loop = asyncio.get_running_loop()
    deadline = loop.time() + 3
    while loop.time() < deadline:
        d = (await client.get(f"/api/drills/{did}")).json()
        if any(e["type"] == "host_sequence_error" for e in d["events"]):
            break
        await asyncio.sleep(0.02)

    inv = await _inventory(client, did)
    assert inv["drain_stopped"] is True
    assert inv["status"] == "reconciled"
    assert inv["pending_count"] == 0
    assert inv["not_persisted_count"] == 2
    assert all(e["status"] == "not_persisted" for e in inv["hosts"]["h1"]["entries"])
    assert {(p["host_id"], p["seq"]) for p in inv["not_persisted"]} == {("h1", 1), ("h1", 2)}


async def test_inventory_old_drill_without_receipts_is_unverifiable(tmp_path):
    """旧演练（只有卷上记录、没有凭证）→ 显示无法核对，不编造未落盘。"""
    volume = VolumeStore(tmp_path / "shared")
    receipts = ReceiptStore(tmp_path / "receipts", volume_root=volume.root)
    manager = DrillManager(volume, receipts=receipts)
    app = __import__("app.main", fromlist=["create_app"]).create_app(manager=manager)
    from httpx import ASGITransport, AsyncClient

    legacy_id = "drill-legacy0001"
    (volume.root / "drills" / legacy_id).mkdir(parents=True)
    (volume.root / "drills" / legacy_id / "h1.jsonl").write_text(
        json.dumps(
            {
                "schema": "shutdown-drill/log-record/v1",
                "drill_id": legacy_id,
                "host_id": "h1",
                "seq": 1,
                "level": "INFO",
                "message": "旧演练日志",
            },
            ensure_ascii=False,
        )
        + "\n",
        encoding="utf-8",
    )
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://t") as client:
        inv = await _inventory(client, legacy_id)
        assert inv["status"] == "unverifiable"
        assert inv["unverifiable"] is True
        assert inv["receivable"] is False
        assert inv["receipt_count"] == 0
        assert "无法核对" in inv["summary"]
        # 卷上那条记录被列为“无凭证记录”，但不被算成未落盘
        assert inv["not_persisted_count"] == 0
        assert inv["unclaimed_volume_records"] == [
            {"host_id": "h1", "seq": 1, "volume_path": f"drills/{legacy_id}/h1.jsonl"}
        ]
        # 不存在的演练仍 404
        r = await client.get("/api/drills/drill-nope/inventory")
        assert r.status_code == 404
    await manager.aclose()


async def test_inventory_does_not_block_flushes_and_ignores_torn_tail(env):
    """盘点扫描期间两台主机仍能落盘；扫描看到半行时不误报未落盘。"""
    client = env["client"]
    did = await _create(client, flush_delay_seconds=0.2, ups_remaining_seconds=10.0)
    for msg in ("h1-a", "h1-b", "h1-c"):
        await _submit(client, did, "h1", msg)
    for msg in ("h2-a", "h2-b", "h2-c"):
        await _submit(client, did, "h2", msg)
    await client.post(f"/api/drills/{did}/power-outage")

    # 收尾进行中并发盘点，至少 3 次；期间两台主机应继续完成全部落盘
    invs = []
    loop = asyncio.get_running_loop()
    end = loop.time() + 1.5
    while loop.time() < end:
        invs.append(await _inventory(client, did))
        await asyncio.sleep(0.05)

    # 全部记录最终都应落盘
    d = await _wait_terminal(client, did)
    assert d["hosts"]["h1"]["persisted_log_count"] == 3
    assert d["hosts"]["h2"]["persisted_log_count"] == 3
    assert d["phase"] == "succeeded"

    # 盘点过程中从未把“暂时未写”误报成 not_persisted
    for inv in invs:
        assert inv["not_persisted_count"] == 0

    # 人为在卷文件末尾追加半行（模拟并发写者残留），盘点应识别为残行而非缺记录
    volume_file = env["volume"].root / "drills" / did / "h1.jsonl"
    with volume_file.open("a", encoding="utf-8") as fh:
        fh.write('{"schema": "shutdown-drill/log-record/v1", "host_id": "h1", "seq": 4')
    inv = await _inventory(client, did)
    assert inv["not_persisted_count"] == 0
    issues = [v for v in inv["volume_issues"] if v["torn_tail_ignored"]]
    assert issues and issues[0]["torn_tail_ignored"] == 1
    assert issues[0]["bad_lines"] == 0


async def test_race_record_on_disk_but_not_registered_is_disk_confirmed(env):
    """恰好赶上补写：卷上已有完整记录（内存尚未登记）时算已落盘，且下次查询不误报。"""
    client = env["client"]
    did = await _create(client, ups_remaining_seconds=10.0)
    await _submit(client, did, "h1", "刚好补写")
    record = env["manager"].get(did).hosts["h1"].logs[0]
    # 模拟“补写协程刚把记录追加到卷，但内存登记还没执行”
    await asyncio.to_thread(
        env["volume"].append_record, did, "h1", record.volume_record(did)
    )
    record.persisted = False

    inv = await _inventory(client, did)
    entry = inv["hosts"]["h1"]["entries"][0]
    assert entry["status"] == "disk_confirmed"
    assert entry["on_volume"] is True
    assert inv["not_persisted_count"] == 0

    # 下一次查询：内存补登记后转为 consistent，仍不会误报未落盘
    inv2 = await _inventory(client, did)
    assert inv2["hosts"]["h1"]["entries"][0]["status"] == "consistent"
    assert inv2["not_persisted_count"] == 0
    d = (await client.get(f"/api/drills/{did}")).json()
    # 下一次查询已把卷上记录补登记进内存
    assert d["hosts"]["h1"]["logs"][0]["persisted"] is True


async def test_inventory_does_not_block_two_host_flushes(env, monkeypatch):
    """盘点慢（模拟大卷扫描）时，两台主机仍能各自落盘，不被盘点阻塞。"""
    client = env["client"]
    did = await _create(client, flush_delay_seconds=0.05, ups_remaining_seconds=10.0)
    for msg in ("h1-x", "h1-y"):
        await _submit(client, did, "h1", msg)
    for msg in ("h2-x", "h2-y"):
        await _submit(client, did, "h2", msg)

    original_scan = env["volume"].scan_drill.__func__

    def slow_scan(self, drill_id):
        # 阻塞式 sleep 在 to_thread 中执行，不应影响事件循环里的主机协程
        import time as _t

        _t.sleep(0.6)
        return original_scan(self, drill_id)

    monkeypatch.setattr(type(env["volume"]), "scan_drill", slow_scan)
    await client.post(f"/api/drills/{did}/power-outage")
    # 在盘点“占着”扫描的 0.6s 内，两台主机仍应完成落盘与关机回执
    inv = await _inventory(client, did)
    assert inv["drill_id"] == did  # 盘点本身正常返回，未被阻塞扫描拖垮
    d = await _wait_terminal(client, did)
    assert d["hosts"]["h1"]["persisted_log_count"] == 2
    assert d["hosts"]["h2"]["persisted_log_count"] == 2
    assert d["phase"] == "succeeded"
