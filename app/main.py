"""FastAPI 应用：UPS 停电停机演练。

启动（本地）：
    SHARED_VOLUME_DIR=./data/shared uvicorn app.main:app --reload --port 8000
容器：
    docker compose up --build
接口文档：http://localhost:8000/docs
演练看板：http://localhost:8000/
"""

from __future__ import annotations

import asyncio
import os
from pathlib import Path
from typing import Any

from fastapi import Body, FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse
from pydantic import ValidationError

from .engine import ApiError, DrillManager
from .receipts import ReceiptStore
from .schemas import DrillConfigIn, LogIn
from .volume import VolumeStore

BASE_DIR = Path(__file__).resolve().parent.parent
STATIC_DIR = BASE_DIR / "static"

# 一键场景预设：参数刻意取短时序，API 试跑十几秒内可见完整结局。
SCENARIO_PRESETS: dict[str, dict[str, Any]] = {
    "normal": {
        "description": "正常停机：两台主机均收尾落盘并确认关机，存储随后确认，UPS 时限内成功。",
        "config": {
            "flush_delay_seconds": 0.35,
            "shutdown_ack_delay_seconds": 0.8,
            "storage_ack_delay_seconds": 0.8,
            "ups_remaining_seconds": 12.0,
            "late_ack_delay_seconds": 1.5,
            "hosts": {},
        },
        "logs": {
            "h1": [
                ("INFO", "计费系统日志批次 A-001：电费结算任务开始"),
                ("WARN", "计费系统日志批次 A-002：UPS 负载 62%，请关注"),
            ],
            "h2": [
                ("INFO", "网关访问日志 B-001：收盘后批量对账请求 200 OK"),
                ("ERROR", "网关访问日志 B-002：与存储的一次写入重试成功"),
            ],
        },
    },
    "lost-contact": {
        "description": "失联超时：h2 失联无回执，h1 照常收尾确认；闸门不开，存储指令不下发；"
        "UPS 耗尽判失败并列出 h2 与存储；h2 迟到回执不改判。",
        "config": {
            "flush_delay_seconds": 0.3,
            "shutdown_ack_delay_seconds": 0.7,
            "storage_ack_delay_seconds": 0.7,
            "ups_remaining_seconds": 5.0,
            "late_ack_delay_seconds": 1.2,
            "hosts": {"h2": {"unreachable": True}},
        },
        "logs": {
            "h1": [
                ("INFO", "主机 h1 日志 C-001：核心库增量备份完成"),
                ("INFO", "主机 h1 日志 C-002：连接共享卷，等待落盘队列清空"),
            ],
            "h2": [
                ("INFO", "主机 h2 日志 D-001：日志采集 agent 缓存 128 条"),
                ("WARN", "主机 h2 日志 D-002：管理通道心跳丢失（模拟失联）"),
            ],
        },
    },
    "storage-timeout": {
        "description": "存储超时：两台主机正常确认并下发存储指令，但存储回执慢于 UPS 时限；"
        "判失败且未确认设备仅为共享存储。",
        "config": {
            "flush_delay_seconds": 0.1,
            "shutdown_ack_delay_seconds": 0.2,
            "storage_ack_delay_seconds": 3.0,
            "ups_remaining_seconds": 1.2,
            "late_ack_delay_seconds": 0.5,
            "hosts": {},
        },
        "logs": {
            "h1": [("INFO", "主机 h1 日志 E-001：快速收尾一条")],
            "h2": [("INFO", "主机 h2 日志 E-001：快速收尾一条")],
        },
    },
}


def _parse_config(payload: dict[str, Any] | None) -> DrillConfigIn:
    try:
        return DrillConfigIn(**(payload or {}))
    except ValidationError as exc:
        # 只保留可 JSON 序列化的字段；pydantic v2 的 errors() 可能在 ctx 中
        # 携带原始异常对象，直接交给 JSONResponse 会渲染失败。
        detail = [
            {"loc": list(err.get("loc", [])), "msg": err.get("msg"), "type": err.get("type")}
            for err in exc.errors()
        ]
        raise HTTPException(status_code=422, detail=detail) from exc


def create_app(manager: DrillManager | None = None) -> FastAPI:
    """构造应用；测试可注入使用临时卷目录的 manager。"""
    if manager is None:
        volume_root = os.environ.get("SHARED_VOLUME_DIR", str(BASE_DIR / "data" / "shared"))
        receipt_root = os.environ.get("RECEIPT_DIR", str(BASE_DIR / "data" / "receipts"))
        # 凭证目录必须与共享卷独立：即使两个环境变量误配成同一路径也立即报错。
        receipts = ReceiptStore(receipt_root, volume_root=volume_root)
        manager = DrillManager(VolumeStore(volume_root), receipts=receipts)

    app = FastAPI(
        title="UPS 停电停机演练 API",
        version="1.0.0",
        description=(
            "机房停电应急演练：向两台日志主机提交日志，设置落盘延迟、关机回执延迟、"
            "主机失联与 UPS 剩余供电时间；断电后主机拒收新日志、先落盘再关机；"
            "双主机确认后才停共享存储；UPS 耗尽仍未确认则失败并列出未确认设备；"
            "终判后迟到回执不改判。共享卷日志可从磁盘回读。"
            "提交日志先写独立持久目录的受理凭证（写失败即拒收），"
            "并可随时按主机+序号盘点已受理日志是否写进共享卷（重启后仍可用）。"
        ),
    )
    app.state.manager = manager
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_methods=["*"],
        allow_headers=["*"],
    )

    @app.exception_handler(ApiError)
    async def _api_error_handler(_request: Any, exc: ApiError) -> JSONResponse:
        return JSONResponse(
            status_code=exc.status,
            content={"error": {"code": exc.code, "message": exc.message}},
        )

    @app.get("/healthz", tags=["meta"], summary="健康检查")
    async def healthz() -> dict[str, Any]:
        return {"status": "ok", "service": "ups-shutdown-drill", "version": app.version}

    @app.get("/", include_in_schema=False, summary="演练看板")
    async def dashboard() -> Any:
        index = STATIC_DIR / "index.html"
        if index.is_file():
            return FileResponse(index)
        return JSONResponse(
            {"message": "看板静态文件缺失；请访问 /docs 使用 API。", "docs": "/docs"}
        )

    # ------------------------------------------------------------- 演练 CRUD

    @app.get("/api/drills", tags=["drills"], summary="列出全部演练")
    async def list_drills() -> dict[str, Any]:
        return {"drills": manager.list_summaries()}

    @app.post("/api/drills", tags=["drills"], summary="创建演练（可带完整参数）")
    async def create_drill(payload: dict[str, Any] | None = Body(default=None)) -> dict[str, Any]:
        config = _parse_config(payload)
        drill = manager.create_drill(config)
        return manager.drill_dict(drill)

    @app.get("/api/drills/{drill_id}", tags=["drills"], summary="查询演练完整状态与事件流")
    async def get_drill(drill_id: str) -> dict[str, Any]:
        return manager.drill_dict(manager.get(drill_id))

    @app.put("/api/drills/{drill_id}/config", tags=["drills"], summary="断电前修改演练参数")
    async def update_config(
        drill_id: str, payload: dict[str, Any] | None = Body(default=None)
    ) -> dict[str, Any]:
        drill = manager.get(drill_id)
        config = _parse_config(payload)
        manager.update_config(drill, config)
        return manager.drill_dict(drill)

    # ------------------------------------------------------------- 日志与断电

    @app.post(
        "/api/drills/{drill_id}/hosts/{host_id}/logs",
        tags=["logs"],
        status_code=202,
        summary="向指定日志主机提交一条日志（仅 ready 阶段受理；先落凭证后返回 202）",
    )
    async def submit_log(drill_id: str, host_id: str, payload: LogIn) -> dict[str, Any]:
        drill = manager.get(drill_id)
        # 先把受理凭证同步写入独立持久目录（失败→503 拒收），
        # 再把日志交给原有收尾流程（断电后由主机协程落卷）。
        record = manager.submit_log(drill, host_id, payload)
        return {"accepted": True, "drill_id": drill_id, "log": record.to_dict()}

    @app.post(
        "/api/drills/{drill_id}/power-outage",
        tags=["drills"],
        summary="触发市电中断，启动停机编排（幂等保护：重复触发返回 409）",
    )
    async def power_outage(drill_id: str) -> dict[str, Any]:
        drill = manager.get(drill_id)
        await manager.trigger_outage(drill)
        return manager.drill_dict(drill)

    # ------------------------------------------------------------- 共享卷

    @app.get(
        "/api/drills/{drill_id}/volume/logs",
        tags=["volume"],
        summary="从共享卷磁盘回读本次演练实际落盘的日志（JSONL 源文件）",
    )
    async def read_volume_logs(drill_id: str) -> dict[str, Any]:
        manager.get(drill_id)  # 404 校验
        return manager.volume.read_drill(drill_id)

    @app.get(
        "/api/volume/files",
        tags=["volume"],
        summary="列出共享卷上的全部文件（真实文件系统视图）",
    )
    async def list_volume_files() -> dict[str, Any]:
        return {"volume_root": str(manager.volume.root), "files": manager.volume.list_files()}

    @app.get(
        "/api/drills/{drill_id}/inventory",
        tags=["inventory"],
        summary="盘点：按主机和序号核对受理凭证与共享卷完整记录（重启后仍可用）",
    )
    async def drill_inventory(drill_id: str) -> dict[str, Any]:
        # 1) 在事件循环内快照“收尾是否仍在进行”（404 校验也在此）；
        # 2) 阻塞式磁盘扫描放到线程池，不阻塞两台主机的落盘协程。
        snapshot = manager.inventory_snapshot(drill_id)
        return await asyncio.to_thread(manager.inventory, drill_id, snapshot)

    # ------------------------------------------------------------- 一键场景

    @app.get("/api/scenarios", tags=["scenarios"], summary="查看内置试跑场景")
    async def list_scenarios() -> dict[str, Any]:
        return {
            name: {"description": spec["description"], "config": spec["config"]}
            for name, spec in SCENARIO_PRESETS.items()
        }

    @app.post("/api/scenarios/{name}/run", tags=["scenarios"], summary="一键跑通内置场景")
    async def run_scenario(name: str, payload: dict[str, Any] | None = Body(default=None)) -> dict[str, Any]:
        preset = SCENARIO_PRESETS.get(name)
        if preset is None:
            raise ApiError(
                404,
                "UNKNOWN_SCENARIO",
                f"未知场景 {name!r}，可选: {sorted(SCENARIO_PRESETS)}",
            )
        merged: dict[str, Any] = {**preset["config"], **(payload or {})}
        if payload and "hosts" in payload:
            merged["hosts"] = {**preset["config"]["hosts"], **payload["hosts"]}
        config = _parse_config(merged)
        drill = manager.create_drill(config)
        for host_id, entries in preset["logs"].items():
            for level, message in entries:
                manager.submit_log(drill, host_id, LogIn(message=message, level=level))
        await manager.trigger_outage(drill)
        return manager.drill_dict(drill)

    return app


# uvicorn app.main:app 使用的模块级应用（读取 SHARED_VOLUME_DIR）。
app = create_app()
