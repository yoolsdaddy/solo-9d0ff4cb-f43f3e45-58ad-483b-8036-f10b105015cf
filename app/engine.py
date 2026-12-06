"""停机演练引擎。

状态机
------
Drill.phase:

    ready ──power-outage──▶ outage ──全部设备在 UPS 时限内确认──▶ succeeded
                               │
                               └──UPS 供电耗尽（看门狗）──────▶ failed

规则落地
--------
1. 断电瞬间 ``phase=outage``，此后日志提交一律被 API 层拒绝（409）。
2. 每台主机的收尾协程：先按受理顺序、以 ``flush_delay_seconds`` 为每条延迟
   把已受理日志逐条写入共享卷（真实 JSONL + fsync）；全部落盘后才下发
   关机指令；可达主机再等 ``ack_delay_seconds`` 收到回执并置 confirmed。
3. 两台主机都 confirmed 后，编排器才下发共享存储停机指令；存储经
   ``storage_ack_delay_seconds`` 后确认；全部确认则 succeeded。
4. UPS 看门狗在 ``ups_remaining_seconds`` 后无条件终判 failed，
   ``unconfirmed_devices`` 列出所有未确认关机的设备
   （失联主机 + 尚未收到指令/回执的存储）。
5. 终判后到达的任何回执只记入 ``late_receipts`` 与事件流，绝不回改状态
   或结论；编排器也不会再下发任何停机指令。
"""

from __future__ import annotations

import asyncio
import itertools
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any

from .schemas import DrillConfigIn, HostConfigIn, LogIn
from .volume import VolumeStore

HOST_IDS = ("h1", "h2")
HOST_NAMES: dict[str, str] = {"h1": "日志主机 h1", "h2": "日志主机 h2"}
STORAGE_ID = "storage"
STORAGE_NAME = "共享存储"

PHASE_READY = "ready"
PHASE_OUTAGE = "outage"
PHASE_SUCCEEDED = "succeeded"
PHASE_FAILED = "failed"

# 设备/主机阶段
HOST_ACCEPTING = "accepting"
HOST_DRAINING = "draining"
HOST_SHUTTING_DOWN = "shutting_down"
HOST_CONFIRMED = "confirmed"

STORAGE_IDLE = "idle"          # 尚未收到停机指令（主机未全部确认）
STORAGE_COMMANDED = "commanded"  # 已下发指令，等待回执
STORAGE_CONFIRMED = "confirmed"


class ApiError(Exception):
    """带 HTTP 状态码与机器可读 code 的业务错误。"""

    def __init__(self, status: int, code: str, message: str):
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message


def now_iso() -> str:
    return datetime.now().astimezone().isoformat(timespec="milliseconds")


def _deadline_wall(seconds: float) -> str:
    return (datetime.now().astimezone() + timedelta(seconds=seconds)).isoformat(
        timespec="milliseconds"
    )


@dataclass
class Event:
    seq: int
    wall: str
    type: str
    message: str
    elapsed: float | None = None
    data: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "seq": self.seq,
            "wall": self.wall,
            "elapsed_seconds_since_outage": self.elapsed,
            "type": self.type,
            "message": self.message,
            "data": self.data,
        }


@dataclass
class LogRecord:
    seq: int
    host_id: str
    level: str
    message: str
    accepted_wall: str
    flush_delay_seconds: float
    persisted: bool = False
    persisted_wall: str | None = None
    elapsed_persisted: float | None = None
    volume_path: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "seq": self.seq,
            "host_id": self.host_id,
            "level": self.level,
            "message": self.message,
            "accepted_wall": self.accepted_wall,
            "flush_delay_seconds": self.flush_delay_seconds,
            "persisted": self.persisted,
            "persisted_wall": self.persisted_wall,
            "elapsed_seconds_since_outage": self.elapsed_persisted,
            "volume_path": self.volume_path,
        }

    def volume_record(self, drill_id: str) -> dict[str, Any]:
        """写入共享卷 JSONL 的记录结构（与 API 回读结构一致）。"""
        return {
            "schema": "shutdown-drill/log-record/v1",
            "drill_id": drill_id,
            "host_id": self.host_id,
            "seq": self.seq,
            "level": self.level,
            "message": self.message,
            "accepted_at": self.accepted_wall,
            "persisted_at": self.persisted_wall,
            "flush_delay_seconds": self.flush_delay_seconds,
        }


@dataclass
class HostState:
    id: str
    name: str
    unreachable: bool
    flush_delay_seconds: float
    ack_delay_seconds: float
    phase: str = HOST_ACCEPTING
    shutdown_command_wall: str | None = None
    shutdown_command_elapsed: float | None = None
    confirmed_wall: str | None = None
    confirmed_elapsed: float | None = None
    logs: list[LogRecord] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "name": self.name,
            "kind": "log_host",
            "unreachable": self.unreachable,
            "phase": self.phase,
            "flush_delay_seconds": self.flush_delay_seconds,
            "ack_delay_seconds": self.ack_delay_seconds,
            "accepted_log_count": len(self.logs),
            "persisted_log_count": sum(1 for r in self.logs if r.persisted),
            "shutdown_command_wall": self.shutdown_command_wall,
            "shutdown_command_elapsed_seconds": self.shutdown_command_elapsed,
            "confirmed_wall": self.confirmed_wall,
            "confirmed_elapsed_seconds": self.confirmed_elapsed,
            "logs": [r.to_dict() for r in self.logs],
        }


@dataclass
class StorageState:
    id: str = STORAGE_ID
    name: str = STORAGE_NAME
    kind: str = "shared_storage"
    ack_delay_seconds: float = 1.0
    phase: str = STORAGE_IDLE
    command_wall: str | None = None
    command_elapsed: float | None = None
    confirmed_wall: str | None = None
    confirmed_elapsed: float | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "name": self.name,
            "kind": self.kind,
            "phase": self.phase,
            "ack_delay_seconds": self.ack_delay_seconds,
            "command_wall": self.command_wall,
            "command_elapsed_seconds": self.command_elapsed,
            "confirmed_wall": self.confirmed_wall,
            "confirmed_elapsed_seconds": self.confirmed_elapsed,
        }


@dataclass
class Drill:
    id: str
    config: DrillConfigIn
    created_wall: str
    volume: VolumeStore
    phase: str = PHASE_READY
    outage_wall: str | None = None
    outage_mono: float | None = None
    deadline_wall: str | None = None
    deadline_mono: float | None = None
    hosts: dict[str, HostState] = field(default_factory=dict)
    storage: StorageState = field(default_factory=StorageState)
    events: list[Event] = field(default_factory=list)
    late_receipts: list[dict[str, Any]] = field(default_factory=list)
    unconfirmed_devices: list[dict[str, Any]] = field(default_factory=list)
    failure_reason: str | None = None
    terminal: bool = False
    terminal_event: asyncio.Event = field(default_factory=asyncio.Event)
    all_hosts_confirmed_event: asyncio.Event = field(default_factory=asyncio.Event)
    storage_confirmed_event: asyncio.Event = field(default_factory=asyncio.Event)
    orchestrator_task: asyncio.Task[None] | None = None
    watchdog_task: asyncio.Task[None] | None = None
    storage_task: asyncio.Task[None] | None = None
    host_tasks: list[asyncio.Task[None]] = field(default_factory=list)
    late_tasks: list[asyncio.Task[None]] = field(default_factory=list)
    _event_seq: itertools.count = field(default_factory=itertools.count)


class DrillManager:
    """管理全部演练实例及其后台协程（单进程、单事件循环）。"""

    def __init__(self, volume: VolumeStore):
        self.volume = volume
        self.drills: dict[str, Drill] = {}

    # ------------------------------------------------------------------ 基础

    def get(self, drill_id: str) -> Drill:
        drill = self.drills.get(drill_id)
        if drill is None:
            raise ApiError(404, "DRILL_NOT_FOUND", f"演练不存在: {drill_id}")
        return drill

    def list_summaries(self) -> list[dict[str, Any]]:
        return [
            {
                "id": d.id,
                "phase": d.phase,
                "created_wall": d.created_wall,
                "outage_wall": d.outage_wall,
                "accepted_log_count": sum(len(h.logs) for h in d.hosts.values()),
                "persisted_log_count": sum(
                    1 for h in d.hosts.values() for r in h.logs if r.persisted
                ),
                "unconfirmed_count": len(d.unconfirmed_devices),
                "ups_remaining_seconds": round(self.ups_remaining(d), 3),
            }
            for d in self.drills.values()
        ]

    def add_event(
        self,
        drill: Drill,
        event_type: str,
        message: str,
        data: dict[str, Any] | None = None,
        *,
        elapsed: float | None = None,
    ) -> Event:
        if elapsed is None and drill.outage_mono is not None:
            elapsed = round(time.monotonic() - drill.outage_mono, 3)
        event = Event(
            seq=next(drill._event_seq),
            wall=now_iso(),
            type=event_type,
            message=message,
            elapsed=elapsed,
            data=data or {},
        )
        drill.events.append(event)
        return event

    def ups_remaining(self, drill: Drill) -> float:
        if drill.deadline_mono is None:
            return float(drill.config.ups_remaining_seconds)
        return max(0.0, drill.deadline_mono - time.monotonic())

    # ------------------------------------------------------------- 生命周期

    def create_drill(self, config: DrillConfigIn | None = None) -> Drill:
        cfg = config or DrillConfigIn()
        drill_id = "drill-" + uuid.uuid4().hex[:12]
        hosts: dict[str, HostState] = {}
        for host_id in HOST_IDS:
            hc: HostConfigIn = cfg.hosts.get(host_id) or HostConfigIn()
            hosts[host_id] = HostState(
                id=host_id,
                name=HOST_NAMES[host_id],
                unreachable=hc.unreachable,
                flush_delay_seconds=(
                    cfg.flush_delay_seconds
                    if hc.flush_delay_seconds is None
                    else hc.flush_delay_seconds
                ),
                ack_delay_seconds=(
                    cfg.shutdown_ack_delay_seconds
                    if hc.ack_delay_seconds is None
                    else hc.ack_delay_seconds
                ),
            )
        drill = Drill(
            id=drill_id,
            config=cfg,
            created_wall=now_iso(),
            volume=self.volume,
            hosts=hosts,
            storage=StorageState(ack_delay_seconds=cfg.storage_ack_delay_seconds),
        )
        self.drills[drill_id] = drill
        self.add_event(
            drill,
            "drill_created",
            f"演练 {drill_id} 已创建：市电正常，可向两台主机提交日志并调整参数。",
            {"config": cfg.model_dump()},
        )
        return drill

    def update_config(self, drill: Drill, config: DrillConfigIn) -> Drill:
        if drill.phase != PHASE_READY:
            raise ApiError(
                409,
                "CONFIG_LOCKED",
                "断电后演练参数已锁定，不能修改；请新建一次演练。",
            )
        drill.config = config
        for host_id, host in drill.hosts.items():
            hc = config.hosts.get(host_id) or HostConfigIn()
            host.unreachable = hc.unreachable
            host.flush_delay_seconds = (
                config.flush_delay_seconds
                if hc.flush_delay_seconds is None
                else hc.flush_delay_seconds
            )
            host.ack_delay_seconds = (
                config.shutdown_ack_delay_seconds
                if hc.ack_delay_seconds is None
                else hc.ack_delay_seconds
            )
        drill.storage.ack_delay_seconds = config.storage_ack_delay_seconds
        self.add_event(
            drill, "config_updated", "演练参数已更新。", {"config": config.model_dump()}
        )
        return drill

    def submit_log(self, drill: Drill, host_id: str, payload: LogIn) -> LogRecord:
        host = drill.hosts.get(host_id)
        if host is None:
            raise ApiError(
                404, "UNKNOWN_HOST", f"未知主机 id: {host_id}，只支持 {HOST_IDS}"
            )
        if drill.phase != PHASE_READY:
            # 核心规则：断电后主机拒收新日志。
            raise ApiError(
                409,
                "LOG_REJECTED_POWER_LOST",
                f"市电已中断（演练阶段 {drill.phase}），{host.name} 拒收新日志。",
            )
        record = LogRecord(
            seq=len(host.logs) + 1,
            host_id=host_id,
            level=payload.level,
            message=payload.message,
            accepted_wall=now_iso(),
            flush_delay_seconds=host.flush_delay_seconds,
        )
        host.logs.append(record)
        self.add_event(
            drill,
            "log_accepted",
            f"{host.name} 受理日志 #{record.seq}（{record.level}）：{record.message}",
            {
                "host_id": host_id,
                "seq": record.seq,
                "level": record.level,
                "message": record.message,
                "flush_delay_seconds": record.flush_delay_seconds,
            },
        )
        return record

    async def trigger_outage(self, drill: Drill) -> Drill:
        if drill.phase != PHASE_READY:
            raise ApiError(
                409,
                "OUTAGE_ALREADY_STARTED",
                f"断电流程已启动（当前阶段 {drill.phase}），不能重复触发。",
            )
        drill.phase = PHASE_OUTAGE
        drill.outage_mono = time.monotonic()
        drill.outage_wall = now_iso()
        drill.deadline_mono = drill.outage_mono + drill.config.ups_remaining_seconds
        drill.deadline_wall = _deadline_wall(drill.config.ups_remaining_seconds)
        self.add_event(
            drill,
            "power_outage",
            f"市电中断！UPS 接管供电，剩余 {drill.config.ups_remaining_seconds:g}s；"
            "两台主机即日起拒收新日志，先收尾已受理日志再关机。",
            {
                "ups_remaining_seconds": drill.config.ups_remaining_seconds,
                "deadline_wall": drill.deadline_wall,
            },
            elapsed=0.0,
        )
        drill.orchestrator_task = asyncio.create_task(self._orchestrate(drill))
        return drill

    # ------------------------------------------------------------- 编排协程

    async def _orchestrate(self, drill: Drill) -> None:
        drill.watchdog_task = asyncio.create_task(self._ups_watchdog(drill))
        try:
            drill.host_tasks = [
                asyncio.create_task(self._host_sequence(drill, host))
                for host in drill.hosts.values()
            ]

            hosts_waiter = asyncio.create_task(drill.all_hosts_confirmed_event.wait())
            terminal_waiter = asyncio.create_task(drill.terminal_event.wait())
            await asyncio.wait(
                {hosts_waiter, terminal_waiter},
                return_when=asyncio.FIRST_COMPLETED,
            )
            for waiter in (hosts_waiter, terminal_waiter):
                if not waiter.done():
                    waiter.cancel()

            if drill.terminal:
                # UPS 看门狗已终判失败；主机协程继续跑完，其回执将走迟到记录。
                return

            # 闸门：两台主机都确认关机后，才下发存储停机指令。
            self._command_storage(drill)
            drill.storage_task = asyncio.create_task(self._storage_sequence(drill))

            storage_waiter = asyncio.create_task(drill.storage_confirmed_event.wait())
            terminal_waiter = asyncio.create_task(drill.terminal_event.wait())
            await asyncio.wait(
                {storage_waiter, terminal_waiter},
                return_when=asyncio.FIRST_COMPLETED,
            )
            for waiter in (storage_waiter, terminal_waiter):
                if not waiter.done():
                    waiter.cancel()
            # 成功终判由 _ingest_storage_ack 完成；失败终判由看门狗完成。
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # 编排异常也要让演练进入终态，避免 API 永久挂起
            self.add_event(
                drill, "orchestrator_error", f"编排器异常: {exc!r}", {"error": repr(exc)}
            )
            if not drill.terminal:
                self._finalize_failure(drill, reason="orchestrator_error")

    async def _ups_watchdog(self, drill: Drill) -> None:
        """UPS 时限到点即判失败；演练提前成功时 terminal_event 置位后正常退出。"""
        try:
            await asyncio.wait_for(
                drill.terminal_event.wait(),
                timeout=drill.config.ups_remaining_seconds,
            )
        except asyncio.TimeoutError:
            self._finalize_failure(drill, reason="ups_exhausted")

    async def _host_sequence(self, drill: Drill, host: HostState) -> None:
        try:
            # 1) 收尾：把已受理日志逐条写入共享卷。
            host.phase = HOST_DRAINING
            self.add_event(
                drill,
                "host_draining",
                f"{host.name} 进入收尾：等待 {len(host.logs)} 条已受理日志写入共享卷。",
                {"host_id": host.id, "pending_logs": len(host.logs)},
            )
            for record in host.logs:
                if record.persisted:
                    continue
                await asyncio.sleep(record.flush_delay_seconds)
                path = await asyncio.to_thread(
                    self.volume.append_record,
                    drill.id,
                    host.id,
                    record.volume_record(drill.id),
                )
                record.persisted = True
                record.persisted_wall = now_iso()
                record.elapsed_persisted = self._elapsed(drill)
                record.volume_path = str(path.relative_to(self.volume.root))
                self.add_event(
                    drill,
                    "log_persisted",
                    f"{host.name} 日志 #{record.seq} 已落盘：{record.volume_path}",
                    {
                        "host_id": host.id,
                        "seq": record.seq,
                        "path": record.volume_path,
                        "message": record.message,
                    },
                    elapsed=record.elapsed_persisted,
                )

            # 2) 日志全部落盘后才关机。
            host.phase = HOST_SHUTTING_DOWN
            host.shutdown_command_wall = now_iso()
            host.shutdown_command_elapsed = self._elapsed(drill)
            self.add_event(
                drill,
                "host_shutdown_command",
                f"日志已全部落盘，向 {host.name} 下发关机指令"
                f"（模拟回执延迟 {host.ack_delay_seconds:g}s，失联={host.unreachable}）。",
                {
                    "host_id": host.id,
                    "ack_delay_seconds": host.ack_delay_seconds,
                    "unreachable": host.unreachable,
                },
                elapsed=host.shutdown_command_elapsed,
            )

            if host.unreachable:
                self.add_event(
                    drill,
                    "host_unreachable",
                    f"{host.name} 失联：供电窗口内无关机回执；另一台主机不受影响，照常收尾。",
                    {"host_id": host.id},
                )
                # 终判后再模拟一条迟到回执，专门验证“不改判”。
                drill.late_tasks.append(
                    asyncio.create_task(self._simulate_late_receipt(drill, host))
                )
                return

            await asyncio.sleep(host.ack_delay_seconds)
            self._ingest_host_ack(drill, host, source="shutdown_ack")
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self.add_event(
                drill,
                "host_sequence_error",
                f"{host.name} 收尾协程异常: {exc!r}",
                {"host_id": host.id, "error": repr(exc)},
            )

    async def _simulate_late_receipt(self, drill: Drill, host: HostState) -> None:
        """失联主机：等演练终判后，模拟一条姗姗来迟的关机回执。"""
        try:
            await drill.terminal_event.wait()
            await asyncio.sleep(drill.config.late_ack_delay_seconds)
            self._ingest_host_ack(drill, host, source="simulated_late_ack")
        except asyncio.CancelledError:
            raise

    def _ingest_host_ack(
        self, drill: Drill, host: HostState, *, source: str
    ) -> None:
        # 终判后的回执一律只记录、不改判、不触发后续指令。
        if drill.terminal:
            receipt = {
                "device_id": host.id,
                "device_name": host.name,
                "kind": "log_host",
                "source": source,
                "received_wall": now_iso(),
                "elapsed_seconds_since_outage": self._elapsed(drill),
                "verdict_at_receipt": drill.phase,
                "note": "演练已终判，迟到回执仅记录，不改变结论与设备确认状态。",
            }
            drill.late_receipts.append(receipt)
            self.add_event(
                drill,
                "late_ack_ignored",
                f"收到 {host.name} 的关机回执（来源 {source}），但演练已判定为 "
                f"{drill.phase}；该回执登记为迟到回执，不改判。",
                {"host_id": host.id, "receipt": receipt},
                elapsed=receipt["elapsed_seconds_since_outage"],
            )
            return

        host.phase = HOST_CONFIRMED
        host.confirmed_wall = now_iso()
        host.confirmed_elapsed = self._elapsed(drill)
        self.add_event(
            drill,
            "host_confirmed",
            f"{host.name} 已确认关机（断电后 t+{host.confirmed_elapsed:.2f}s）。",
            {
                "host_id": host.id,
                "confirmed_elapsed_seconds": host.confirmed_elapsed,
                "source": source,
            },
        )
        if all(h.phase == HOST_CONFIRMED for h in drill.hosts.values()):
            drill.all_hosts_confirmed_event.set()

    def _command_storage(self, drill: Drill) -> None:
        storage = drill.storage
        storage.phase = STORAGE_COMMANDED
        storage.command_wall = now_iso()
        storage.command_elapsed = self._elapsed(drill)
        self.add_event(
            drill,
            "storage_shutdown_command",
            "两台日志主机均已确认关机，闸门满足：下发共享存储停机指令。",
            {
                "storage_id": storage.id,
                "ack_delay_seconds": storage.ack_delay_seconds,
                "command_elapsed_seconds": storage.command_elapsed,
            },
            elapsed=storage.command_elapsed,
        )

    async def _storage_sequence(self, drill: Drill) -> None:
        try:
            await asyncio.sleep(drill.storage.ack_delay_seconds)
            self._ingest_storage_ack(drill)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self.add_event(
                drill,
                "storage_sequence_error",
                f"存储收尾协程异常: {exc!r}",
                {"error": repr(exc)},
            )

    def _ingest_storage_ack(self, drill: Drill) -> None:
        storage = drill.storage
        if drill.terminal:
            receipt = {
                "device_id": storage.id,
                "device_name": storage.name,
                "kind": "shared_storage",
                "source": "storage_ack",
                "received_wall": now_iso(),
                "elapsed_seconds_since_outage": self._elapsed(drill),
                "verdict_at_receipt": drill.phase,
                "note": "演练已终判，存储迟到回执仅记录，不改判。",
            }
            drill.late_receipts.append(receipt)
            self.add_event(
                drill,
                "late_ack_ignored",
                f"收到 {storage.name} 的关机回执，但演练已判定为 {drill.phase}；"
                "迟到回执不改判。",
                {"receipt": receipt},
                elapsed=receipt["elapsed_seconds_since_outage"],
            )
            return

        storage.phase = STORAGE_CONFIRMED
        storage.confirmed_wall = now_iso()
        storage.confirmed_elapsed = self._elapsed(drill)
        drill.storage_confirmed_event.set()
        self.add_event(
            drill,
            "storage_confirmed",
            f"{storage.name} 已确认关机（断电后 t+{storage.confirmed_elapsed:.2f}s）。",
            {"confirmed_elapsed_seconds": storage.confirmed_elapsed},
        )
        self._finalize_success(drill)

    # ------------------------------------------------------------- 终判

    def _finalize_success(self, drill: Drill) -> None:
        if drill.terminal:
            return
        drill.phase = PHASE_SUCCEEDED
        drill.terminal = True
        drill.unconfirmed_devices = []
        remaining = self.ups_remaining(drill)
        drill.terminal_event.set()
        self.add_event(
            drill,
            "drill_succeeded",
            f"演练成功：两台日志主机与共享存储均在 UPS 供电耗尽前确认关机，"
            f"判胜时 UPS 尚余 {remaining:.2f}s。",
            {"ups_remaining_seconds": round(remaining, 3)},
        )

    def _finalize_failure(self, drill: Drill, *, reason: str) -> None:
        if drill.terminal:
            return
        drill.phase = PHASE_FAILED
        drill.terminal = True
        drill.failure_reason = reason
        unconfirmed: list[dict[str, Any]] = []
        for host in drill.hosts.values():
            if host.phase != HOST_CONFIRMED:
                if host.phase == HOST_ACCEPTING:
                    detail = "断电后未进入收尾（异常）"
                elif host.phase == HOST_DRAINING:
                    detail = "日志仍在落盘，尚未完成关机"
                elif host.unreachable:
                    detail = "主机失联，供电窗口内未收到关机确认"
                else:
                    detail = "已下发关机指令，但 UPS 耗尽前未收到确认"
                unconfirmed.append(
                    {
                        "device_id": host.id,
                        "name": host.name,
                        "kind": "log_host",
                        "state": host.phase,
                        "detail": detail,
                    }
                )
        storage = drill.storage
        if storage.phase != STORAGE_CONFIRMED:
            if storage.phase == STORAGE_IDLE:
                detail = "未下发存储停机指令：两台日志主机未全部确认关机"
            else:
                detail = "已下发存储停机指令，但 UPS 耗尽前未收到关机确认"
            unconfirmed.append(
                {
                    "device_id": storage.id,
                    "name": storage.name,
                    "kind": "shared_storage",
                    "state": storage.phase,
                    "detail": detail,
                }
            )
        drill.unconfirmed_devices = unconfirmed
        drill.terminal_event.set()
        names = "、".join(item["name"] for item in unconfirmed) or "无"
        self.add_event(
            drill,
            "drill_failed",
            f"UPS 供电耗尽，演练失败：{len(unconfirmed)} 台设备未确认关机（{names}）。"
            "此后不再下发停机指令；迟到回执只记录，不改判。",
            {
                "reason": reason,
                "unconfirmed_devices": unconfirmed,
                "ups_remaining_seconds": 0.0,
            },
            elapsed=drill.config.ups_remaining_seconds,
        )

    # ------------------------------------------------------------- 序列化/清理

    @staticmethod
    def _elapsed(drill: Drill) -> float | None:
        if drill.outage_mono is None:
            return None
        return round(time.monotonic() - drill.outage_mono, 3)

    def drill_dict(self, drill: Drill) -> dict[str, Any]:
        return {
            "id": drill.id,
            "phase": drill.phase,
            "terminal": drill.terminal,
            "failure_reason": drill.failure_reason,
            "created_wall": drill.created_wall,
            "outage_wall": drill.outage_wall,
            "deadline_wall": drill.deadline_wall,
            "config": drill.config.model_dump(),
            "ups": {
                "budget_seconds": drill.config.ups_remaining_seconds,
                "remaining_seconds": round(self.ups_remaining(drill), 3),
                "deadline_wall": drill.deadline_wall,
            },
            "elapsed_seconds_since_outage": self._elapsed(drill),
            "hosts": {hid: host.to_dict() for hid, host in drill.hosts.items()},
            "storage": drill.storage.to_dict(),
            "unconfirmed_devices": drill.unconfirmed_devices,
            "late_receipts": drill.late_receipts,
            "events": [event.to_dict() for event in drill.events],
        }

    async def aclose(self) -> None:
        """应用关闭时取消全部演练后台协程。"""
        tasks: list[asyncio.Task[Any]] = []
        for drill in self.drills.values():
            for task in (
                drill.orchestrator_task,
                drill.watchdog_task,
                drill.storage_task,
                *drill.host_tasks,
                *drill.late_tasks,
            ):
                if task is not None and not task.done():
                    tasks.append(task)
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
