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
from datetime import datetime
from pathlib import Path
from typing import Any

_SAFE = set("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_")


def _check_component(value: str, what: str) -> str:
    if not value or any(ch not in _SAFE for ch in value):
        raise ValueError(f"非法的 {what}: {value!r}")
    return value


class VolumeStore:
    """对共享卷目录的薄封装；所有写操作都是追加式 JSONL。"""

    def __init__(self, root: str | Path):
        self.root = Path(root).expanduser()
        self.root.mkdir(parents=True, exist_ok=True)

    def drill_dir(self, drill_id: str) -> Path:
        _check_component(drill_id, "drill_id")
        path = self.root / "drills" / drill_id
        path.mkdir(parents=True, exist_ok=True)
        return path

    def append_record(self, drill_id: str, host_id: str, record: dict[str, Any]) -> Path:
        """把一条日志作为一行 JSON 追加到该主机的 JSONL 文件并落盘。"""
        _check_component(host_id, "host_id")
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

    def read_drill(self, drill_id: str) -> dict[str, Any]:
        """从共享卷磁盘回读某次演练的全部主机日志文件。"""
        _check_component(drill_id, "drill_id")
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
