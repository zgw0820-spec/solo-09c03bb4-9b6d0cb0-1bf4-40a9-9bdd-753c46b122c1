"""SQLite 存储层：盘面 + 备份轮次进度。

表结构
------
meta            单行元数据（块大小、总块数）。
disk_blocks     当前盘面。只存非零块；行缺失即代表 4 KiB 全零块。
dirty_blocks    自“上次成功备份基准”以来写过的块号（每块一行，天然去重）。
backup_rounds   每个备份轮次的状态机：open -> confirmed / abandoned。
round_blocks    轮次包含的块号（开轮时的脏集快照，每块一行）。
round_writes    开轮期间被写过的块号（确认时据此重建下一轮脏集）。
retained        轮次内按 COW 留存的旧内容；每块最多留存一份。
fetched         备份端已成功取走的块号（确认前置条件）。

并发模型
--------
进程内单连接 + 一把可重入锁，所有读写在一个事务里完成；
部署固定单 uvicorn worker（多 worker 不共享内存状态，见 README 说明）。
"""

from __future__ import annotations

import os
import sqlite3
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Optional

from . import config

# 轮次状态。
OPEN = "open"
CONFIRMED = "confirmed"
ABANDONED = "abandoned"


class BackupError(Exception):
    """业务错误，附带 HTTP 状态码。"""

    def __init__(self, status_code: int, detail: str):
        super().__init__(detail)
        self.status_code = status_code
        self.detail = detail


SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (
    id           INTEGER PRIMARY KEY CHECK (id = 1),
    block_size   INTEGER NOT NULL,
    total_blocks INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS disk_blocks (
    block_no INTEGER PRIMARY KEY,
    data     BLOB NOT NULL
);

CREATE TABLE IF NOT EXISTS dirty_blocks (
    block_no INTEGER PRIMARY KEY
);

CREATE TABLE IF NOT EXISTS backup_rounds (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    state           TEXT NOT NULL CHECK (state IN ('open', 'confirmed', 'abandoned')),
    opened_at       TEXT NOT NULL DEFAULT (datetime('now')),
    finished_at     TEXT,
    baseline_round  INTEGER
);

CREATE TABLE IF NOT EXISTS round_blocks (
    round_id INTEGER NOT NULL REFERENCES backup_rounds(id),
    block_no INTEGER NOT NULL,
    PRIMARY KEY (round_id, block_no)
);

CREATE TABLE IF NOT EXISTS round_writes (
    round_id INTEGER NOT NULL REFERENCES backup_rounds(id),
    block_no INTEGER NOT NULL,
    PRIMARY KEY (round_id, block_no)
);

CREATE TABLE IF NOT EXISTS retained (
    round_id INTEGER NOT NULL REFERENCES backup_rounds(id),
    block_no INTEGER NOT NULL,
    data     BLOB NOT NULL,
    PRIMARY KEY (round_id, block_no)
);

CREATE TABLE IF NOT EXISTS fetched (
    round_id INTEGER NOT NULL REFERENCES backup_rounds(id),
    block_no INTEGER NOT NULL,
    PRIMARY KEY (round_id, block_no)
);

CREATE INDEX IF NOT EXISTS idx_round_writes_round ON round_writes(round_id);
CREATE INDEX IF NOT EXISTS idx_retained_round ON retained(round_id);
CREATE INDEX IF NOT EXISTS idx_fetched_round ON fetched(round_id);
"""


class BackupDB:
    def __init__(self, path: Optional[str] = None, total: Optional[int] = None):
        self.path = path or config.db_path()
        parent = os.path.dirname(os.path.abspath(self.path))
        os.makedirs(parent, exist_ok=True)
        self._lock = threading.RLock()
        self.conn = sqlite3.connect(
            self.path,
            check_same_thread=False,
            isolation_level=None,  # 显式事务，避免驱动自动 BEGIN 的惊喜。
        )
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA foreign_keys=ON")
        self.conn.execute("PRAGMA synchronous=FULL")
        # executescript 会隐式提交，不能放在显式事务里。
        self.conn.executescript(SCHEMA)
        with self._tx():
            row = self.conn.execute(
                "SELECT block_size, total_blocks FROM meta WHERE id = 1"
            ).fetchone()
            if row is None:
                self.conn.execute(
                    "INSERT INTO meta(id, block_size, total_blocks) VALUES (1, ?, ?)",
                    (config.BLOCK_SIZE, total or config.total_blocks()),
                )
        # 重启恢复：未确认的轮次按放弃处理（题目硬性要求）。
        self.abandon_unfinished_on_startup()

    # ------------------------------------------------------------------ 基础
    @contextmanager
    def _tx(self) -> Iterator[None]:
        with self._lock:
            self.conn.execute("BEGIN IMMEDIATE")
            try:
                yield
            except Exception:
                self.conn.execute("ROLLBACK")
                raise
            else:
                self.conn.execute("COMMIT")

    def meta(self) -> dict:
        with self._lock:
            row = self.conn.execute(
                "SELECT block_size, total_blocks FROM meta WHERE id = 1"
            ).fetchone()
            return {"block_size": row["block_size"], "total_blocks": row["total_blocks"]}

    def open_round_id(self) -> Optional[int]:
        with self._lock:
            row = self.conn.execute(
                "SELECT id FROM backup_rounds WHERE state = ? ORDER BY id DESC LIMIT 1",
                (OPEN,),
            ).fetchone()
            return row["id"] if row else None

    def _get_round(self, round_id: int) -> sqlite3.Row:
        row = self.conn.execute(
            "SELECT * FROM backup_rounds WHERE id = ?", (round_id,)
        ).fetchone()
        if row is None:
            raise BackupError(404, f"轮次 {round_id} 不存在")
        return row

    def _require_open(self, round_id: int) -> sqlite3.Row:
        row = self._get_round(round_id)
        if row["state"] != OPEN:
            raise BackupError(
                409, f"轮次 {round_id} 状态为 {row['state']}，仅 open 轮次可操作"
            )
        return row

    def abandon_unfinished_on_startup(self) -> list[int]:
        """启动恢复：把所有 open 轮次标记为 abandoned。"""
        with self._tx():
            rows = self.conn.execute(
                "SELECT id FROM backup_rounds WHERE state = ?", (OPEN,)
            ).fetchall()
            ids = [r["id"] for r in rows]
            for rid in ids:
                self._abandon_locked(rid)
        return ids

    # ------------------------------------------------------------------ 写盘
    def _write_block_locked(self, block_no: int, data: bytes, open_id: Optional[int]) -> None:
        """在已持有事务/锁的前提下写一个 4 KiB 块，含 COW 与脏集维护。

        调用方必须已经开启事务；`open_id` 为该事务里查到的 open 轮次。
        """
        if open_id is not None:
            in_round = self.conn.execute(
                "SELECT 1 FROM round_blocks WHERE round_id = ? AND block_no = ?",
                (open_id, block_no),
            ).fetchone()
            if in_round is not None:
                # 轮内块首次被写：留存旧内容（每块最多一份，之后不再覆盖）。
                retained = self.conn.execute(
                    "SELECT 1 FROM retained WHERE round_id = ? AND block_no = ?",
                    (open_id, block_no),
                ).fetchone()
                if retained is None:
                    old = self.conn.execute(
                        "SELECT data FROM disk_blocks WHERE block_no = ?",
                        (block_no,),
                    ).fetchone()
                    old_data = old["data"] if old is not None else b"\x00" * config.BLOCK_SIZE
                    self.conn.execute(
                        "INSERT INTO retained(round_id, block_no, data) VALUES (?, ?, ?)",
                        (open_id, block_no, old_data),
                    )
            # 记录本期间写过的块，确认后成为下轮脏集（即使块不在本轮快照里）。
            self.conn.execute(
                "INSERT OR IGNORE INTO round_writes(round_id, block_no) VALUES (?, ?)",
                (open_id, block_no),
            )

        # 更新盘面：零块直接删行，保持“缺省即零块”的不变量。
        if data == b"\x00" * config.BLOCK_SIZE:
            self.conn.execute("DELETE FROM disk_blocks WHERE block_no = ?", (block_no,))
        else:
            self.conn.execute(
                "INSERT INTO disk_blocks(block_no, data) VALUES (?, ?) "
                "ON CONFLICT(block_no) DO UPDATE SET data = excluded.data",
                (block_no, data),
            )

        # 全局脏集只在没有 open 轮次时直接维护；
        # 有 open 轮次时由 confirm 时按 round_writes 重建，避免把下轮增量提前污染。
        if open_id is None:
            self.conn.execute(
                "INSERT OR IGNORE INTO dirty_blocks(block_no) VALUES (?)", (block_no,)
            )

    def write_block(self, block_no: int, data: bytes) -> dict:
        """按 4 KiB 块写盘；开轮期间自动做 COW 留存。"""
        total = self.meta()["total_blocks"]
        if not 0 <= block_no < total:
            raise BackupError(400, f"块号越界: {block_no}，合法范围 [0, {total - 1}]")
        if len(data) != config.BLOCK_SIZE:
            raise BackupError(
                400, f"数据长度必须恰为 {config.BLOCK_SIZE} 字节，收到 {len(data)}"
            )

        with self._tx():
            open_id = self.open_round_id()
            self._write_block_locked(block_no, data, open_id)

        return {"block_no": block_no, "bytes": len(data)}

    # ----------------------------------------------------------- 字节区间读写
    def _check_range(self, offset: int, length: int) -> None:
        """校验 NBD 风格的字节区间：512 对齐、单次 <= 1 MiB、不越过盘尾。"""
        if offset < 0:
            raise BackupError(400, f"偏移不能为负: {offset}")
        if length < 0:
            raise BackupError(400, f"长度不能为负: {length}")
        if offset % config.SECTOR_SIZE or length % config.SECTOR_SIZE:
            raise BackupError(
                400,
                f"偏移和长度必须按 {config.SECTOR_SIZE} 字节对齐，"
                f"收到 offset={offset} length={length}",
            )
        if length > config.MAX_TRANSFER:
            raise BackupError(
                400, f"单次最多 {config.MAX_TRANSFER} 字节，收到 {length}"
            )
        total_bytes = self.meta()["total_blocks"] * config.BLOCK_SIZE
        if offset + length > total_bytes:
            raise BackupError(
                400, f"区间越界: [{offset}, {offset + length})，盘大小 {total_bytes} 字节"
            )

    def write_range(self, offset: int, data: bytes) -> None:
        """写一段字节区间（可能跨多个 4 KiB 块），整段在一个事务里生效。

        先读出被覆盖块的最新内容做字节级合并，再复用整块写路径。因为读取与写入
        都在同一把锁/同一事务内完成，同一块不同扇区的并发写会串行叠加，两次成功
        的写入都会保留；跨块的一次写要么全生效、要么全不生效。
        """
        length = len(data)
        self._check_range(offset, length)
        if length == 0:
            return

        first_block = offset // config.BLOCK_SIZE
        last_block = (offset + length - 1) // config.BLOCK_SIZE

        with self._tx():
            open_id = self.open_round_id()
            for block_no in range(first_block, last_block + 1):
                block_start = block_no * config.BLOCK_SIZE
                # 本请求在该块内覆盖的字节范围 [seg_start, seg_end)。
                seg_start = max(offset, block_start) - block_start
                seg_end = min(offset + length, block_start + config.BLOCK_SIZE) - block_start

                row = self.conn.execute(
                    "SELECT data FROM disk_blocks WHERE block_no = ?", (block_no,)
                ).fetchone()
                old_data = row["data"] if row is not None else b"\x00" * config.BLOCK_SIZE
                new_data = old_data[:seg_start] + data[
                    block_start + seg_start - offset: block_start + seg_end - offset
                ] + old_data[seg_end:]

                self._write_block_locked(block_no, new_data, open_id)

    def read_range(self, offset: int, length: int) -> bytes:
        """读一段字节区间（可能跨多个 4 KiB 块）。"""
        self._check_range(offset, length)
        if length == 0:
            return b""

        first_block = offset // config.BLOCK_SIZE
        last_block = (offset + length - 1) // config.BLOCK_SIZE
        with self._lock:
            rows = self.conn.execute(
                "SELECT block_no, data FROM disk_blocks "
                "WHERE block_no BETWEEN ? AND ? ORDER BY block_no",
                (first_block, last_block),
            ).fetchall()
        present = {row["block_no"]: row["data"] for row in rows}
        buf = bytearray()
        for block_no in range(first_block, last_block + 1):
            buf += present.get(block_no, b"\x00" * config.BLOCK_SIZE)
        start = offset - first_block * config.BLOCK_SIZE
        return bytes(buf[start:start + length])

    def flush(self) -> None:
        """把已提交的写入落稳到磁盘（FLUSH 语义）。

        每次写事务都以 synchronous=FULL 提交，正常情况下 WAL 已 fsync；
        这里再主动做一次 FULL checkpoint，确保 WAL 内容进入主库文件。
        """
        with self._lock:
            self.conn.execute("PRAGMA wal_checkpoint(FULL)")

    def read_block(self, block_no: int) -> bytes:
        total = self.meta()["total_blocks"]
        if not 0 <= block_no < total:
            raise BackupError(400, f"块号越界: {block_no}，合法范围 [0, {total - 1}]")
        with self._lock:
            row = self.conn.execute(
                "SELECT data FROM disk_blocks WHERE block_no = ?", (block_no,)
            ).fetchone()
            return row["data"] if row is not None else b"\x00" * config.BLOCK_SIZE

    def dirty_count(self) -> int:
        with self._lock:
            return self.conn.execute("SELECT COUNT(*) c FROM dirty_blocks").fetchone()["c"]

    def status(self) -> dict:
        with self._lock:
            m = self.meta()
            stored = self.conn.execute("SELECT COUNT(*) c FROM disk_blocks").fetchone()["c"]
            open_id = self.open_round_id()
            round_info = None
            if open_id is not None:
                total_in_round = self.conn.execute(
                    "SELECT COUNT(*) c FROM round_blocks WHERE round_id = ?", (open_id,)
                ).fetchone()["c"]
                fetched = self.conn.execute(
                    "SELECT COUNT(*) c FROM fetched WHERE round_id = ?", (open_id,)
                ).fetchone()["c"]
                retained = self.conn.execute(
                    "SELECT COUNT(*) c FROM retained WHERE round_id = ?", (open_id,)
                ).fetchone()["c"]
                round_info = {
                    "round_id": open_id,
                    "blocks": total_in_round,
                    "fetched": fetched,
                    "retained_old_copies": retained,
                    "remaining": total_in_round - fetched,
                }
            last = self.conn.execute(
                "SELECT id, state, finished_at FROM backup_rounds "
                "WHERE state = ? ORDER BY id DESC LIMIT 1",
                (CONFIRMED,),
            ).fetchone()
            return {
                "block_size": m["block_size"],
                "total_blocks": m["total_blocks"],
                "stored_nonzero_blocks": stored,
                "dirty_blocks_since_baseline": self.dirty_count(),
                "open_round": round_info,
                "last_confirmed_round": dict(last) if last else None,
            }

    # ------------------------------------------------------------------ 备份轮次
    def open_round(self) -> dict:
        """开一轮备份：只快照块号，不复制任何数据块。"""
        with self._tx():
            existing = self.open_round_id()
            if existing is not None:
                raise BackupError(409, f"已有 open 轮次 {existing}，一次只开一轮")
            last_baseline = self.conn.execute(
                "SELECT id FROM backup_rounds WHERE state = ? ORDER BY id DESC LIMIT 1",
                (CONFIRMED,),
            ).fetchone()
            cur = self.conn.execute(
                "INSERT INTO backup_rounds(state, baseline_round) VALUES (?, ?)",
                (OPEN, last_baseline["id"] if last_baseline else None),
            )
            round_id = cur.lastrowid
            # 脏集块号快照（INSERT...SELECT，不碰 disk_blocks 的数据）。
            self.conn.execute(
                "INSERT INTO round_blocks(round_id, block_no) "
                "SELECT ?, block_no FROM dirty_blocks",
                (round_id,),
            )
            count = self.conn.execute(
                "SELECT COUNT(*) c FROM round_blocks WHERE round_id = ?", (round_id,)
            ).fetchone()["c"]
        return {"round_id": round_id, "block_count": count}

    def list_round_blocks(self, round_id: int, offset: int, limit: int) -> dict:
        """分页列出本轮要备份的块号（每块只出现一次，按块号升序）。"""
        with self._lock:
            self._require_open(round_id)
            total = self.conn.execute(
                "SELECT COUNT(*) c FROM round_blocks WHERE round_id = ?", (round_id,)
            ).fetchone()["c"]
            rows = self.conn.execute(
                "SELECT rb.block_no, "
                "EXISTS(SELECT 1 FROM fetched f WHERE f.round_id = rb.round_id "
                "AND f.block_no = rb.block_no) AS fetched "
                "FROM round_blocks rb WHERE rb.round_id = ? "
                "ORDER BY rb.block_no LIMIT ? OFFSET ?",
                (round_id, limit, offset),
            ).fetchall()
        return {
            "round_id": round_id,
            "total": total,
            "offset": offset,
            "limit": limit,
            "blocks": [
                {"block_no": r["block_no"], "fetched": bool(r["fetched"])} for r in rows
            ],
        }

    def fetch_blocks(self, round_id: int, block_nos: list[int]) -> list[dict]:
        """取块内容：优先返回 COW 留存的开轮时旧内容，并登记为已取。"""
        if not block_nos:
            raise BackupError(400, "block_nos 不能为空")
        if len(block_nos) > 8192:
            raise BackupError(400, "单次最多取 8192 块")
        if len(set(block_nos)) != len(block_nos):
            raise BackupError(400, "block_nos 存在重复")
        total = self.meta()["total_blocks"]
        bad = [b for b in block_nos if not 0 <= b < total]
        if bad:
            raise BackupError(400, f"块号越界: {bad[:8]}")

        result: list[dict] = []
        with self._tx():
            self._require_open(round_id)
            for bno in block_nos:
                member = self.conn.execute(
                    "SELECT 1 FROM round_blocks WHERE round_id = ? AND block_no = ?",
                    (round_id, bno),
                ).fetchone()
                if member is None:
                    raise BackupError(404, f"块 {bno} 不属于轮次 {round_id}")
                retained = self.conn.execute(
                    "SELECT data FROM retained WHERE round_id = ? AND block_no = ?",
                    (round_id, bno),
                ).fetchone()
                if retained is not None:
                    # 开轮后被写过：给备份端的是开轮时刻的旧内容。
                    data = retained["data"]
                else:
                    row = self.conn.execute(
                        "SELECT data FROM disk_blocks WHERE block_no = ?", (bno,)
                    ).fetchone()
                    data = row["data"] if row is not None else b"\x00" * config.BLOCK_SIZE
                result.append({"block_no": bno, "data": data})
                self.conn.execute(
                    "INSERT OR IGNORE INTO fetched(round_id, block_no) VALUES (?, ?)",
                    (round_id, bno),
                )
        return result

    def confirm_round(self, round_id: int) -> dict:
        """确认本轮成功：推进基准，开轮后的写入留给下轮。"""
        with self._tx():
            self._require_open(round_id)
            total_in_round = self.conn.execute(
                "SELECT COUNT(*) c FROM round_blocks WHERE round_id = ?", (round_id,)
            ).fetchone()["c"]
            fetched = self.conn.execute(
                "SELECT COUNT(*) c FROM fetched WHERE round_id = ?", (round_id,)
            ).fetchone()["c"]
            if fetched != total_in_round:
                raise BackupError(
                    409,
                    f"轮次 {round_id} 尚有 {total_in_round - fetched} 块未取走，不能确认",
                )

            # 重建脏集 = 开轮期间写过的块（确认之后这些才属于“自新基准以来”）。
            self.conn.execute("DELETE FROM dirty_blocks")
            self.conn.execute(
                "INSERT OR IGNORE INTO dirty_blocks(block_no) "
                "SELECT block_no FROM round_writes WHERE round_id = ?",
                (round_id,),
            )
            new_dirty = self.conn.execute(
                "SELECT COUNT(*) c FROM dirty_blocks"
            ).fetchone()["c"]

            self.conn.execute(
                "UPDATE backup_rounds SET state = ?, finished_at = datetime('now') WHERE id = ?",
                (CONFIRMED, round_id),
            )
            # 留存内容与进度只服务于本轮，确认后即可释放。
            for table in ("retained", "fetched", "round_blocks", "round_writes"):
                self.conn.execute(
                    f"DELETE FROM {table} WHERE round_id = ?", (round_id,)
                )
        return {
            "round_id": round_id,
            "state": CONFIRMED,
            "baseline_advanced": True,
            "dirty_blocks_for_next_round": new_dirty,
        }

    def _abandon_locked(self, round_id: int) -> None:
        # 基准不推进：开轮期间写过的块相对原基准都属于增量，
        # 必须并入脏集，否则轮外新写块会在放弃后被永久漏备。
        self.conn.execute(
            "INSERT OR IGNORE INTO dirty_blocks(block_no) "
            "SELECT block_no FROM round_writes WHERE round_id = ?",
            (round_id,),
        )
        self.conn.execute(
            "UPDATE backup_rounds SET state = ?, finished_at = datetime('now') WHERE id = ?",
            (ABANDONED, round_id),
        )
        for table in ("retained", "fetched", "round_blocks", "round_writes"):
            self.conn.execute(f"DELETE FROM {table} WHERE round_id = ?", (round_id,))

    def abandon_round(self, round_id: int) -> dict:
        """放弃本轮：基准不动，之后仍按原基准取数（即下轮重新包含这些块）。"""
        with self._tx():
            self._require_open(round_id)
            self._abandon_locked(round_id)
            dirty = self.conn.execute(
                "SELECT COUNT(*) c FROM dirty_blocks"
            ).fetchone()["c"]
        return {
            "round_id": round_id,
            "state": ABANDONED,
            "baseline_advanced": False,
            "dirty_blocks_kept": dirty,
        }

    def round_state(self, round_id: int) -> dict:
        with self._lock:
            row = self._get_round(round_id)
            info = {
                "round_id": row["id"],
                "state": row["state"],
                "opened_at": row["opened_at"],
                "finished_at": row["finished_at"],
                "baseline_round": row["baseline_round"],
            }
            if row["state"] == OPEN:
                info["blocks"] = self.conn.execute(
                    "SELECT COUNT(*) c FROM round_blocks WHERE round_id = ?", (round_id,)
                ).fetchone()["c"]
                info["fetched"] = self.conn.execute(
                    "SELECT COUNT(*) c FROM fetched WHERE round_id = ?", (round_id,)
                ).fetchone()["c"]
                info["retained_old_copies"] = self.conn.execute(
                    "SELECT COUNT(*) c FROM retained WHERE round_id = ?", (round_id,)
                ).fetchone()["c"]
            return info

    def close(self) -> None:
        with self._lock:
            self.conn.close()
