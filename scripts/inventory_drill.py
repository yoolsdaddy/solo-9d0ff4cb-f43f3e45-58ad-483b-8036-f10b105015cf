#!/usr/bin/env python3
"""盘点 API 专项走查（仅依赖标准库）。

覆盖三条运维视角的核对路径：
  1. 收尾进行中盘点 → 缺记录标“待落盘”，随后补写完成再盘点 → 已落盘；
  2. 旧演练（卷上有数据、没有受理凭证）→ 显示“无法核对”；
  3. 服务重启后盘点 → 内存丢失仍能核对，缺记录标“未落盘”。

用法：
  python3 scripts/inventory_drill.py mid-drain   # 需已启动服务
  python3 scripts/inventory_drill.py legacy
  python3 scripts/inventory_drill.py all

重启场景会自行启动/停止子进程 uvicorn，建议配合 `--base` 与临时数据目录：
  SHARED_VOLUME_DIR=/tmp/x/shared RECEIPT_DIR=/tmp/x/receipts \
    python3 scripts/inventory_drill.py restart
"""

from __future__ import annotations

import argparse
import json
import os
import signal
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

DEFAULT_BASE = os.environ.get("API_BASE", "http://127.0.0.1:8000").rstrip("/")


def call(method: str, path: str, body: dict[str, Any] | None = None,
         base: str = DEFAULT_BASE, timeout: float = 10.0) -> tuple[int, Any]:
    data = None
    headers = {"Accept": "application/json"}
    if body is not None:
        data = json.dumps(body, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json; charset=utf-8"
    req = urllib.request.Request(base + path, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8")
            return resp.status, json.loads(raw) if raw else {}
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", "replace")
        try:
            return exc.code, json.loads(raw)
        except json.JSONDecodeError:
            return exc.code, {"raw": raw}


def _create(client_base: str, **config: Any) -> str:
    cfg = {"flush_delay_seconds": 0.3, "shutdown_ack_delay_seconds": 0.2,
           "storage_ack_delay_seconds": 0.2, "ups_remaining_seconds": 12.0, "hosts": {}}
    cfg.update(config)
    status, drill = call("POST", "/api/drills", cfg, base=client_base)
    assert status == 200, drill
    return drill["id"]


def _submit(client_base: str, did: str, host: str, message: str) -> None:
    status, body = call("POST", f"/api/drills/{did}/hosts/{host}/logs",
                        {"message": message}, base=client_base)
    assert status == 202, body


def _inventory(client_base: str, did: str) -> dict[str, Any]:
    status, body = call("GET", f"/api/drills/{did}/inventory", base=client_base)
    assert status == 200, body
    return body


def _wait_terminal(client_base: str, did: str, timeout: float = 20.0) -> dict[str, Any]:
    deadline = time.time() + timeout
    while time.time() < deadline:
        status, drill = call("GET", f"/api/drills/{did}", base=client_base)
        if status == 200 and drill.get("terminal"):
            return drill
        time.sleep(0.05)
    raise AssertionError("演练未在时限内进入终态")


def _print_inventory(inv: dict[str, Any], label: str) -> None:
    print(f"    [{label}] status={inv['status']} receipts={inv['receipt_count']} "
          f"persisted={inv['persisted_count']} pending={inv['pending_count']} "
          f"not_persisted={inv['not_persisted_count']}")
    for hid, h in inv.get("hosts", {}).items():
        if h["receipt_count"]:
            print(f"        {hid}: 凭证 {h['receipt_count']} / 已落盘 {h['persisted_count']} "
                  f"/ 待落盘 {h['pending_count']} / 未落盘 {h['not_persisted_count']}")


def scenario_mid_drain(base: str) -> bool:
    print("=" * 78)
    print("场景 mid-drain：收尾中盘点为待落盘，补写完成后为已落盘")
    print("=" * 78)
    did = _create(base)
    _submit(base, did, "h1", "h1 待落盘 1")
    _submit(base, did, "h1", "h1 待落盘 2")
    _submit(base, did, "h2", "h2 待落盘 1")
    call("POST", f"/api/drills/{did}/power-outage", base=base)

    time.sleep(0.1)  # 两台主机都在 flush_delay 内，尚未写卷
    inv_mid = _inventory(base, did)
    _print_inventory(inv_mid, "收尾中")
    ok_mid = (
        inv_mid["status"] == "in_progress"
        and inv_mid["not_persisted_count"] == 0
        and inv_mid["pending_count"] == 3
    )

    drill = _wait_terminal(base, did)
    inv_after = _inventory(base, did)
    _print_inventory(inv_after, "终态后")
    ok_after = (
        inv_after["status"] == "reconciled"
        and inv_after["pending_count"] == 0
        and inv_after["not_persisted_count"] == 0
        and inv_after["persisted_count"] == 3
    )
    print(f"    终端阶段 phase={drill['phase']}")
    passed = ok_mid and ok_after
    print(f"  -> {'✅ PASS' if passed else '❌ FAIL'}")
    return passed


def scenario_legacy(base: str) -> bool:
    print("=" * 78)
    print("场景 legacy：旧演练只有卷上数据、没有受理凭证 → 无法核对")
    print("=" * 78)
    volume_dir = Path(os.environ.get("SHARED_VOLUME_DIR", "./data/shared"))
    legacy_id = "drill-legacy-demo01"
    target = volume_dir / "drills" / legacy_id
    target.mkdir(parents=True, exist_ok=True)
    record = {
        "schema": "shutdown-drill/log-record/v1", "drill_id": legacy_id,
        "host_id": "h1", "seq": 1, "level": "INFO", "message": "旧演练日志",
        "accepted_at": "2025-01-01T00:00:00+08:00", "persisted_at": "2025-01-01T00:00:01+08:00",
    }
    (target / "h1.jsonl").write_text(json.dumps(record, ensure_ascii=False) + "\n",
                                     encoding="utf-8")
    inv = _inventory(base, legacy_id)
    _print_inventory(inv, "旧演练")
    print(f"    summary: {inv['summary']}")
    print(f"    无凭证卷记录: {inv['unclaimed_volume_records']}")
    passed = (
        inv["status"] == "unverifiable"
        and inv["unverifiable"] is True
        and inv["receivable"] is False
        and inv["not_persisted_count"] == 0
    )
    print(f"  -> {'✅ PASS' if passed else '❌ FAIL'}")
    return passed


def _start_server(data_dir: Path) -> subprocess.Popen[bytes]:
    env = dict(os.environ)
    env["SHARED_VOLUME_DIR"] = str(data_dir / "shared")
    env["RECEIPT_DIR"] = str(data_dir / "receipts")
    proc = subprocess.Popen(
        [sys.executable, "-m", "uvicorn", "app.main:app", "--host", "127.0.0.1",
         "--port", "8011", "--log-level", "warning"],
        env=env, cwd=str(Path(__file__).resolve().parent.parent),
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    for _ in range(120):
        try:
            status, _body = call("GET", "/healthz", base="http://127.0.0.1:8011")
            if status == 200:
                return proc
        except OSError:
            pass
        time.sleep(0.1)
    proc.kill()
    raise AssertionError("子进程服务未能启动")


def scenario_restart(base: str) -> bool:
    print("=" * 78)
    print("场景 restart：提交后强杀服务（未断电），重启后盘点仍能核对，缺记录=未落盘")
    print("=" * 78)
    data_dir = Path(tempfile.mkdtemp(prefix="inventory-restart-"))
    child_base = "http://127.0.0.1:8011"
    proc = _start_server(data_dir)
    try:
        did = _create(child_base)
        _submit(child_base, did, "h1", "重启前 h1-1")
        _submit(child_base, did, "h1", "重启前 h1-2")
        _submit(child_base, did, "h2", "重启前 h2-1")
        print(f"    已受理 3 条（{did}），未触发断电，直接强杀服务 …")
    finally:
        proc.send_signal(signal.SIGKILL)
        proc.wait(timeout=10)

    proc2 = _start_server(data_dir)
    try:
        inv = _inventory(child_base, did)
        _print_inventory(inv, "重启后")
        print(f"    drill_in_memory={inv['drill_in_memory']} drill_phase={inv['drill_phase']}")
        print(f"    未落盘清单: {inv['not_persisted']}")
        passed = (
            inv["status"] == "reconciled"
            and inv["drill_in_memory"] is False
            and inv["receipt_count"] == 3
            and inv["persisted_count"] == 0
            and inv["pending_count"] == 0
            and inv["not_persisted_count"] == 3
        )
    finally:
        proc2.send_signal(signal.SIGKILL)
        proc2.wait(timeout=10)
    print(f"  -> {'✅ PASS' if passed else '❌ FAIL'}")
    return passed


SCENARIOS = {
    "mid-drain": scenario_mid_drain,
    "legacy": scenario_legacy,
    "restart": scenario_restart,
}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="盘点 API 专项走查")
    parser.add_argument("scenario", choices=[*SCENARIOS, "all"])
    parser.add_argument("--base", default=DEFAULT_BASE)
    args = parser.parse_args(argv)
    names = list(SCENARIOS) if args.scenario == "all" else [args.scenario]
    # restart 自起服务；mid-drain/legacy 用外部服务。
    results = []
    for name in names:
        try:
            results.append((name, SCENARIOS[name](args.base)))
        except AssertionError as exc:
            print(f"  场景 {name} 失败: {exc}")
            results.append((name, False))
    print("\n汇总:")
    for name, ok in results:
        print(f"  {'PASS' if ok else 'FAIL'}  {name}")
    return 0 if all(ok for _, ok in results) else 1


if __name__ == "__main__":
    sys.exit(main())
