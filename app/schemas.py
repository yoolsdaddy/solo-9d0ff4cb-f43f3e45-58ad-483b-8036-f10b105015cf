"""API 请求/配置模型。

时间参数单位均为秒，允许小数（自测可用亚秒级时序）。
语义约定（详见 README）：

* ``flush_delay_seconds``：断电收尾时，每条已受理日志写入共享卷的模拟落盘延迟，
  日志按受理顺序逐条写入。
* ``shutdown_ack_delay_seconds``：可达主机从收到关机指令到回送关机确认的延迟。
* ``storage_ack_delay_seconds``：共享存储从收到停机指令到确认关机的延迟。
* ``ups_remaining_seconds``：断电瞬间 UPS 剩余供电时间，也是演练的总时限。
* ``late_ack_delay_seconds``：失联主机在演练终判后，模拟迟到回执到达的延迟
  （用于验证“迟到回执不改判”）。
* 每台主机可用 ``hosts.h1/h2`` 覆盖上述延迟并单独设置 ``unreachable``。
"""

from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, Field, field_validator

HOST_IDS = ("h1", "h2")
LogLevel = Literal["DEBUG", "INFO", "NOTICE", "WARN", "ERROR", "CRITICAL"]


class HostConfigIn(BaseModel):
    """单台日志主机的演练参数覆盖。"""

    unreachable: bool = Field(
        default=False,
        description="是否模拟主机失联：供电窗口内不回送关机确认（终判后可产生迟到回执）。",
    )
    flush_delay_seconds: float | None = Field(
        default=None, ge=0, le=600, description="覆盖全局落盘延迟；null 用全局值。"
    )
    ack_delay_seconds: float | None = Field(
        default=None, ge=0, le=600, description="覆盖全局关机回执延迟；null 用全局值。"
    )


class DrillConfigIn(BaseModel):
    """一次停机演练的全部可调参数。"""

    flush_delay_seconds: float = Field(
        default=0.5, ge=0, le=600, description="每条日志的共享卷落盘延迟（秒）。"
    )
    shutdown_ack_delay_seconds: float = Field(
        default=1.0, ge=0, le=600, description="日志主机关机回执延迟（秒）。"
    )
    storage_ack_delay_seconds: float = Field(
        default=1.0, ge=0, le=600, description="共享存储关机确认延迟（秒）。"
    )
    ups_remaining_seconds: float = Field(
        default=15.0, gt=0, le=3600, description="断电时 UPS 剩余供电时间（秒），演练总时限。"
    )
    late_ack_delay_seconds: float = Field(
        default=1.5, ge=0, le=600, description="失联主机终判后迟到回执的模拟到达延迟（秒）。"
    )
    hosts: dict[str, HostConfigIn] = Field(
        default_factory=dict,
        description="按 h1/h2 覆盖单机参数，例如 {\"h2\": {\"unreachable\": true}}。",
    )

    @field_validator("hosts")
    @classmethod
    def _known_hosts(cls, value: dict[str, HostConfigIn]) -> dict[str, HostConfigIn]:
        for host_id in value:
            if host_id not in HOST_IDS:
                raise ValueError(f"未知主机 id: {host_id!r}，只支持 {HOST_IDS}")
        return value


class LogIn(BaseModel):
    """向日志主机提交一条日志。"""

    message: str = Field(min_length=1, max_length=4000, description="日志正文。")
    level: LogLevel = Field(default="INFO", description="日志级别。")
