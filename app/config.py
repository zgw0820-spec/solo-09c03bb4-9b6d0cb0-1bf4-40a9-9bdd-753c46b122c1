"""运行期配置，全部来自环境变量，便于容器化。"""

from __future__ import annotations

import os

# 块大小固定为 4 KiB（题目要求）。
BLOCK_SIZE = 4 * 1024

# NBD 扇区对齐粒度与单次请求上限。
SECTOR_SIZE = 512
MAX_TRANSFER = 1024 * 1024  # 1 MiB

# 磁盘总块数：磁盘为定长，初始全零。默认 256 MiB（65536 块）。
DEFAULT_TOTAL_BLOCKS = 64 * 1024


def _int_env(name: str, default: int) -> int:
    raw = os.environ.get(name)
    if raw is None or raw == "":
        return default
    value = int(raw)
    if value <= 0:
        raise ValueError(f"{name} 必须为正整数，收到: {raw!r}")
    return value


def total_blocks() -> int:
    return _int_env("DISK_TOTAL_BLOCKS", DEFAULT_TOTAL_BLOCKS)


def db_path() -> str:
    # 容器里通过环境变量指向 /data/backup.db；本地裸跑默认落到仓库 data/ 下。
    return os.environ.get(
        "BACKUP_DB_PATH",
        os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "data", "backup.db"),
    )


def _bool_env(name: str, default: bool) -> bool:
    raw = os.environ.get(name)
    if raw is None or raw == "":
        return default
    return raw.strip().lower() not in {"0", "false", "no", "off"}


def nbd_enabled() -> bool:
    """是否随 Web 服务一起启动 NBD 导出（默认开启）。"""
    return _bool_env("NBD_ENABLED", True)


def nbd_host() -> str:
    return os.environ.get("NBD_HOST", "0.0.0.0")


def nbd_port() -> int:
    raw = os.environ.get("NBD_PORT", "10809")
    value = int(raw)
    if not 1 <= value <= 65535:
        raise ValueError(f"NBD_PORT 合法范围 [1, 65535]，收到: {raw!r}")
    return value


# 取块接口单页最大条目数。
def max_page_limit() -> int:
    return _int_env("BACKUP_MAX_PAGE_LIMIT", 1024)
