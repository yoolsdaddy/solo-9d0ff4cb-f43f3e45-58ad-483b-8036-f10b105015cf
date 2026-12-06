"""共享卷持久化层。

演练中的“共享卷”是一个真实目录：Docker Compose 里它是命名卷
``shared-logs``，挂载到容器内 ``/data/shared``；本地直跑时默认是
``./data/shared``（可用环境变量 ``SHARED_VOLUME_DIR`` 覆盖）。

每台日志主机的每条已受理日志，在收尾落盘阶段以一行 JSON 追加到
``<root>/drills/<drill_id>/<host_id>.jsonl``，并 ``fsync``。
查询“共享卷上实际落盘的日志”时直接读这些文件，而不是读内存状态，
因此 API 返回的内容与卷上字节一致。
"""

from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any

_SAFE = set("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_")

LOG_RECORD_SCHEMA = "shutdown-drill/log-record/v1"


def check_component(value: str, what: str) -> str:
    """校验路径组件（drill_id/host_id），拒绝目录穿越等非法字符。"""
    if not value or any(ch not in _SAFE for ch in value):
        raise ValueError(f"非法的 {what}: {value!r}")
    return value


@dataclass
class VolumeScan:
    """一次扫描单个 ``<host>.jsonl`` 的单遍统计结果。

    盘点核对只需要 ``host_id`` / ``seq``；本类在单遍顺序读取中同时统计
    “坏行”与“写入中的残行”，避免为同一份报告把文件读两遍
    （盘点会与两台主机的落盘并发进行）。
    """

    filename: str
    line_count: int = 0
    # 能解析且字段完整、可确认“该 (host_id, seq) 已落盘”的日志行
    complete_record_count: int = 0
    bad_line_count: int = 0
    bad_line_sample: str | None = None
    # 文件末尾可能正在写的半行（无换行且 JSON 不完整），不计为坏行
    torn_tail_ignored: int = 0
    # 读取该文件时的 I/O 异常（如权限/占用）；此时统计数字不可信
    read_error: str | None = None
    # (host_id, seq) -> {"file": 文件名, "line": 行号}
    complete_records: dict[tuple[str, int], dict[str, Any]] = field(
        default_factory=dict
    )
    # 同一 (host_id, seq) 在卷上重复出现（用于告警）
    duplicate_record_keys: set[tuple[str, int]] = field(default_factory=set)
    # 有效 JSON 但缺少 host_id / seq / schema / message 的行数
    incomplete_line_count: int = 0

    def scan_file(self, path: Path) -> None:
        with path.open("r", encoding="utf-8") as fh:
            for lineno, raw_line in enumerate(fh, start=1):
                raw = raw_line.strip()
                if not raw:
                    continue
                self.line_count += 1
                try:
                    parsed = json.loads(raw)
                except json.JSONDecodeError:
                    # 末行没有换行符 → 很可能是并发写者刚写了一半。
                    # 这种情况暂不判坏、更不能据此判“未落盘”，单独计数。
                    if not raw_line.endswith("\n"):
                        self.torn_tail_ignored += 1
                    else:
                        self._note_bad(lineno, raw)
                    continue
                if not isinstance(parsed, dict):
                    self._note_bad(lineno, raw)
                    continue
                if not self._is_complete(parsed):
                    self.incomplete_line_count += 1
                    if self.bad_line_sample is None:
                        self.bad_line_sample = f"line {lineno}: 记录字段不完整"
                    continue
                key = (parsed["host_id"], parsed["seq"])
                self.complete_record_count += 1
                if key in self.complete_records:
                    self.duplicate_record_keys.add(key)
                    continue
                self.complete_records[key] = {"file": self.filename, "line": lineno}

    @staticmethod
    def _is_complete(record: dict[str, Any]) -> bool:
        """“完整记录”：schema 正确，且 host_id/seq/level/message 齐备。"""
        seq = record.get("seq")
        return (
            record.get("schema") == LOG_RECORD_SCHEMA
            and isinstance(record.get("host_id"), str)
            and isinstance(seq, int)
            and not isinstance(seq, bool)
            and isinstance(record.get("level"), str)
            and isinstance(record.get("message"), str)
        )

    def _note_bad(self, lineno: int, raw: str) -> None:
        self.bad_line_count += 1
        if self.bad_line_sample is None:
            self.bad_line_sample = f"line {lineno}: {raw[:200]}"


class VolumeStore:
    """对共享卷目录的薄封装；所有写操作都是追加式 JSONL。"""

    def __init__(self, root: str | Path):
        self.root = Path(root).expanduser()
        self.root.mkdir(parents=True, exist_ok=True)

    def drill_dir(self, drill_id: str) -> Path:
        check_component(drill_id, "drill_id")
        path = self.root / "drills" / drill_id
        path.mkdir(parents=True, exist_ok=True)
        return path

    def append_record(self, drill_id: str, host_id: str, record: dict[str, Any]) -> Path:
        """把一条日志作为一行 JSON 追加到该主机的 JSONL 文件并落盘。"""
        check_component(host_id, "host_id")
        path = self.drill_dir(drill_id) / f"{host_id}.jsonl"
        line = json.dumps(record, ensure_ascii=False, sort_keys=True)
        with path.open("a", encoding="utf-8") as fh:
            fh.write(line + "\n")
            fh.flush()
            os.fsync(fh.fileno())
        return path

    @staticmethod
    def _read_jsonl(path: Path) -> list[dict[str, Any]]:
        records: list[dict[str, Any]] = []
        if not path.exists():
            return records
        with path.open("r", encoding="utf-8") as fh:
            for lineno, raw in enumerate(fh, start=1):
                raw = raw.strip()
                if not raw:
                    continue
                try:
                    records.append(json.loads(raw))
                except json.JSONDecodeError:  # 卷被外部写坏时也要能暴露出来
                    records.append({"_parse_error": True, "line": lineno, "raw": raw})
        return records

    def scan_drill(self, drill_id: str) -> tuple[dict[str, "VolumeScan"], list[str]]:
        """一次顺序扫描 ``drills/<drill_id>/*.jsonl``，只取核对所需字段。

        返回 ``(每台主机的扫描结果, 读取异常说明)``。该函数是纯读操作，
        不建目录、不写文件，因此不会与正在落盘的主机协程争用写入。
        注意：文件名只是索引键，卷上记录的归属以记录内的 ``host_id`` 字段为准。
        """
        check_component(drill_id, "drill_id")
        drill_path = self.root / "drills" / drill_id
        scans: dict[str, VolumeScan] = {}
        issues: list[str] = []
        if not drill_path.is_dir():
            return scans, issues
        for path in sorted(drill_path.glob("*.jsonl")):
            scan = VolumeScan(filename=path.name)
            try:
                scan.scan_file(path)
            except OSError as exc:  # 文件被占用/权限异常时仍要输出盘点，但要说明
                issues.append(f"读取 {path.name} 失败: {exc}")
                scan.read_error = str(exc)
            scans[path.stem] = scan
        return scans, issues

    def read_drill(self, drill_id: str) -> dict[str, Any]:
        """从共享卷磁盘回读某次演练的全部主机日志文件。"""
        check_component(drill_id, "drill_id")
        drill_path = self.root / "drills" / drill_id
        files: list[dict[str, Any]] = []
        if drill_path.is_dir():
            for path in sorted(drill_path.glob("*.jsonl")):
                records = self._read_jsonl(path)
                files.append(
                    {
                        "host_id": path.stem,
                        "path": str(path.relative_to(self.root)),
                        "size_bytes": path.stat().st_size,
                        "record_count": len(records),
                        "records": records,
                    }
                )
        return {
            "drill_id": drill_id,
            "volume_root": str(self.root),
            "file_count": len(files),
            "record_count": sum(f["record_count"] for f in files),
            "files": files,
        }

    def list_files(self) -> list[dict[str, Any]]:
        """列出共享卷上的全部文件（用于核对卷内容）。"""
        result: list[dict[str, Any]] = []
        for path in sorted(self.root.rglob("*")):
            if not path.is_file():
                continue
            stat = path.stat()
            result.append(
                {
                    "path": str(path.relative_to(self.root)),
                    "size_bytes": stat.st_size,
                    "mtime": datetime.fromtimestamp(stat.st_mtime).astimezone().isoformat(
                        timespec="seconds"
                    ),
                }
            )
        return result
