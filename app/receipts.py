"""受理凭证持久层。

「受理凭证」是主机**收下**一条日志（HTTP 202）时留下的证据，必须在日志交给
原收尾流程之前独立落盘。它与共享卷是两个互不相干的目录：

* 共享卷 ``SHARED_VOLUME_DIR``：主机收尾时把日志记录写进去（可能有延迟/丢写）。
* 凭证目录 ``RECEIPT_DIR``：提交日志的瞬间同步追加一行凭证并 ``fdatasync``。

因此进程重启、收尾中断后，凭证仍在；盘点 API 只需对比两边的
``(host_id, seq)`` 集合，即可判定哪些已受理日志没有写进共享卷。

设计要点
--------
1. **独立目录**：默认 ``./data/receipts``（容器内 ``/data/receipts``），不与卷共用路径；
   调用方若把二者配置成同一路径会被拒绝，避免“卷故障即凭证一起丢”。
2. **每演练一个 JSONL**，``O_APPEND`` 单写 + ``fdatasync``；崩溃时最多尾部半行，
   读取时跳过残行即可。
3. **幂等**：``(host_id, seq)`` 已有凭证的不再追加，也不覆盖原受理时间，
   重复提交不会产生两条凭证。
4. **只读扫描**：盘点用 ``scan_drill`` 一次顺序读取，不建目录、不写文件。
"""

from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .volume import check_component

RECEIPT_SCHEMA = "shutdown-drill/accept-receipt/v1"


class ReceiptWriteError(Exception):
    """凭证写入失败：调用方必须拒收该日志（不得返回 202）。"""


@dataclass
class ReceiptScan:
    """一次扫描 ``receipts/<drill>/<host>.jsonl`` 的单遍结果。"""

    filename: str
    receipt_count: int = 0
    bad_line_count: int = 0
    bad_line_sample: str | None = None
    read_error: str | None = None
    # (host_id, seq) -> 首条凭证（同一键重复出现时保留最早一条）
    receipts: dict[tuple[str, int], dict[str, Any]] = field(default_factory=dict)


class ReceiptStore:
    """受理凭证目录的封装；写入失败一律抛 ``ReceiptWriteError``。"""

    def __init__(self, root: str | Path, *, volume_root: str | Path | None = None):
        self.root = Path(root).expanduser()
        # 每个凭证文件的已见键集合（仅单进程内有效）：
        # 提交是逐条的，避免每次 has_receipt 都把整份文件重读一遍（O(n²)）。
        self._known_keys: dict[Path, set[tuple[str, int]]] = {}
        if volume_root is not None:
            try:
                if self.root.resolve() == Path(volume_root).expanduser().resolve():
                    raise ValueError(
                        "受理凭证目录不得与共享卷目录相同："
                        f"{self.root}；二者必须独立持久化，请检查 RECEIPT_DIR。"
                    )
            except OSError:
                # 路径尚不存在时 resolve 仍可能失败；此时比较字符串即可
                if str(self.root) == str(Path(volume_root).expanduser()):
                    raise ValueError("受理凭证目录不得与共享卷目录相同。")
        self._ensure_root()

    def _ensure_root(self) -> None:
        try:
            self.root.mkdir(parents=True, exist_ok=True)
        except OSError as exc:
            raise ReceiptWriteError(f"凭证目录不可用 {self.root}: {exc}") from exc

    # ---------------------------------------------------------------- 写入

    def drill_dir(self, drill_id: str) -> Path:
        check_component(drill_id, "drill_id")
        return self.root / drill_id

    def receipt_path(self, drill_id: str, host_id: str) -> Path:
        check_component(host_id, "host_id")
        return self.drill_dir(drill_id) / f"{host_id}.jsonl"

    def has_receipt(self, drill_id: str, host_id: str, seq: int) -> bool:
        """已有该 (host, seq) 的凭证则返回 True（读不到按无凭证处理）。"""
        path = self.receipt_path(drill_id, host_id)
        if not path.is_file():
            return False
        if path not in self._known_keys:
            keys: set[tuple[str, int]] = set()
            try:
                with path.open("r", encoding="utf-8") as fh:
                    for raw in fh:
                        raw = raw.strip()
                        if not raw:
                            continue
                        try:
                            parsed = json.loads(raw)
                        except json.JSONDecodeError:
                            continue
                        if (
                            isinstance(parsed, dict)
                            and isinstance(parsed.get("host_id"), str)
                            and isinstance(parsed.get("seq"), int)
                            and not isinstance(parsed.get("seq"), bool)
                        ):
                            keys.add((parsed["host_id"], parsed["seq"]))
            except OSError:
                return False
            self._known_keys[path] = keys
        return (host_id, seq) in self._known_keys[path]

    def append_receipt(self, drill_id: str, receipt: dict[str, Any]) -> bool:
        """追加一条凭证并落盘；返回 ``True`` 表示本次新写入。

        * ``(host_id, seq)`` 已有凭证时直接返回 ``False``（幂等，不重复追加）。
        * 任何 I/O 失败（含磁盘满、只读挂载、目录创建失败）都抛
          ``ReceiptWriteError``，由 API 层把请求转为拒收。
        """
        host_id = receipt.get("host_id")
        seq = receipt.get("seq")
        if not isinstance(host_id, str) or isinstance(seq, bool) or not isinstance(seq, int):
            raise ReceiptWriteError(f"凭证字段非法: host_id={host_id!r} seq={seq!r}")
        if self.has_receipt(drill_id, host_id, seq):
            return False

        path = self.receipt_path(drill_id, host_id)
        line = json.dumps(receipt, ensure_ascii=False, sort_keys=True)
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            # O_APPEND 保证多进程/多协程追加不覆盖；每次写完 fdatasync 再返回 202。
            fd = os.open(path, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o644)
            try:
                os.write(fd, (line + "\n").encode("utf-8"))
                os.fdatasync(fd)
            finally:
                os.close(fd)
        except OSError as exc:
            raise ReceiptWriteError(
                f"受理凭证写入失败（{path}）: {exc}"
            ) from exc
        self._known_keys.setdefault(path, set()).add((host_id, seq))
        return True

    # ---------------------------------------------------------------- 读取

    def scan_drill(self, drill_id: str) -> tuple[dict[str, ReceiptScan], list[str]]:
        """一次顺序读取该演练全部凭证；纯读，不建目录、不写文件。

        返回 ``({host_id: ReceiptScan}, 读取异常说明)``。
        """
        check_component(drill_id, "drill_id")
        drill_path = self.root / drill_id
        scans: dict[str, ReceiptScan] = {}
        issues: list[str] = []
        if not drill_path.is_dir():
            return scans, issues
        for path in sorted(drill_path.glob("*.jsonl")):
            scan = ReceiptScan(filename=path.name)
            try:
                self._scan_file(path, scan)
            except OSError as exc:
                issues.append(f"读取凭证 {path.name} 失败: {exc}")
                scan.read_error = str(exc)
            scans[path.stem] = scan
        return scans, issues

    @staticmethod
    def _scan_file(path: Path, scan: ReceiptScan) -> None:
        with path.open("r", encoding="utf-8") as fh:
            for lineno, raw in enumerate(fh, start=1):
                raw = raw.strip()
                if not raw:
                    continue
                try:
                    parsed = json.loads(raw)
                except json.JSONDecodeError:
                    scan.bad_line_count += 1
                    if scan.bad_line_sample is None:
                        scan.bad_line_sample = f"line {lineno}: {raw[:200]}"
                    continue
                if not isinstance(parsed, dict):
                    scan.bad_line_count += 1
                    if scan.bad_line_sample is None:
                        scan.bad_line_sample = f"line {lineno}: 非 JSON 对象"
                    continue
                host_id = parsed.get("host_id")
                seq = parsed.get("seq")
                if (
                    not isinstance(host_id, str)
                    or not host_id
                    or isinstance(seq, bool)
                    or not isinstance(seq, int)
                ):
                    scan.bad_line_count += 1
                    if scan.bad_line_sample is None:
                        scan.bad_line_sample = f"line {lineno}: 缺少合法 host_id/seq"
                    continue
                scan.receipt_count += 1
                scan.receipts.setdefault((host_id, seq), parsed)
