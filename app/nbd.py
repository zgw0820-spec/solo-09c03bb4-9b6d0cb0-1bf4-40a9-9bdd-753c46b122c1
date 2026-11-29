"""标准 NBD（Network Block Device）导出，与 HTTP API 共用同一盘面。

协议
----
实现 fixed newstyle 握手（EXPORT_NAME / LIST / INFO / GO），传输阶段支持：

===========  ==========================================================
NBD_CMD_READ   按 512 字节对齐读取，单次最多 1 MiB
NBD_CMD_WRITE  按 512 字节对齐写入，单次最多 1 MiB；跨块写入单事务生效
NBD_CMD_FLUSH  刷盘（WAL checkpoint；写事务本身已 synchronous=FULL）
NBD_CMD_DISC   断开
===========  ==========================================================

写入原子性：只有把整段写入数据从 socket 收齐后才会调用存储层。客户端在数据
收齐前掉线，本请求不会触碰盘面，也不会进入备份轮次进度。存储层的“读改写”在
一把进程内锁 + BEGIN IMMEDIATE 事务中完成，因此同一块不同扇区的并发写入会
串行叠加，两次成功写入都被保留。

部署：与 FastAPI 同进程同 worker 运行（见 app/main.py 的 lifespan），
因此天然共享同一个 `BackupDB` 连接与锁。
"""

from __future__ import annotations

import socket
import socketserver
import struct
import threading
from typing import Optional

from . import config
from .db import BackupDB, BackupError

# ---------------------------------------------------------------- 协议常量
NBDMAGIC = 0x4E42444D41474943
IHAVEOPT = 0x49484156454F5054
OPTION_REPLY_MAGIC = 0x0003E889045565A9
REQUEST_MAGIC = 0x25609513
SIMPLE_REPLY_MAGIC = 0x67446698

# 握手 flags。
NBD_FLAG_FIXED_NEWSTYLE = 1 << 0
NBD_FLAG_NO_ZEROES = 1 << 1
NBD_FLAG_C_FIXED_NEWSTYLE = 1 << 0
NBD_FLAG_C_NO_ZEROES = 1 << 1

# 传输 flags。
NBD_FLAG_HAS_FLAGS = 1 << 0
NBD_FLAG_SEND_FLUSH = 1 << 2
NBD_FLAG_SEND_FUA = 1 << 3
TRANSMISSION_FLAGS = (
    NBD_FLAG_HAS_FLAGS | NBD_FLAG_SEND_FLUSH | NBD_FLAG_SEND_FUA
)

# 选项。
NBD_OPT_EXPORT_NAME = 1
NBD_OPT_ABORT = 2
NBD_OPT_LIST = 3
NBD_OPT_INFO = 6
NBD_OPT_GO = 7
NBD_OPT_STRUCTURED_REPLY = 8

# 选项回复类型。
NBD_REP_ACK = 1
NBD_REP_SERVER = 2
NBD_REP_INFO = 3
NBD_REP_ERR_UNSUP = 0x80000001
NBD_REP_ERR_POLICY = 0x80000002
NBD_REP_ERR_INVALID = 0x80000003
NBD_REP_ERR_UNKNOWN = 0x80000006
NBD_REP_ERR_TOO_BIG = 0x80000009

# INFO 类型。
NBD_INFO_EXPORT = 0
NBD_INFO_NAME = 1
NBD_INFO_DESCRIPTION = 2
NBD_INFO_BLOCK_SIZE = 3

# 命令。
NBD_CMD_READ = 0
NBD_CMD_WRITE = 1
NBD_CMD_DISC = 2
NBD_CMD_FLUSH = 3
NBD_CMD_TRIM = 4
NBD_CMD_CACHE = 5
NBD_CMD_WRITE_ZEROES = 6
NBD_CMD_FLAG_FUA = 1 << 0

# NBD 错误码（errno 值）。
NBD_EINVAL = 22
NBD_EIO = 5
NBD_ENOTSUP = 95

# 单个写请求允许在内存中接收的硬上限；超过则断开连接，绝不落盘。
# 正常请求已由 1 MiB 上限约束，这里只是防御异常对端。
_MAX_WRITE_DRAIN = 16 * 1024 * 1024
_MAX_OPTION_PAYLOAD = 4 * 1024 * 1024


class _Disconnect(Exception):
    """对端在报文中途断开。"""


def _recv_exact(sock: socket.socket, length: int) -> bytes:
    if length == 0:
        return b""
    chunks = bytearray()
    while len(chunks) < length:
        chunk = sock.recv(length - len(chunks))
        if not chunk:
            raise _Disconnect()
        chunks += chunk
    return bytes(chunks)


def _send_all(sock: socket.socket, data: bytes) -> None:
    sock.sendall(data)


class _Handler(socketserver.BaseRequestHandler):
    server: "_NBDTCPServer"

    def handle(self) -> None:  # noqa: D401 - socketserver 回调
        sock: socket.socket = self.request
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        try:
            if not self._negotiate(sock):
                return
            self._transmission(sock)
        except (_Disconnect, ConnectionError, OSError):
            # 客户端提前断开：丢弃本连接，未收齐的写不会落盘。
            return

    # ------------------------------------------------------------ 握手
    def _send_option_reply(
        self, sock: socket.socket, option: int, reply_type: int, payload: bytes = b""
    ) -> None:
        _send_all(
            sock,
            struct.pack(">QIII", OPTION_REPLY_MAGIC, option, reply_type, len(payload))
            + payload,
        )

    def _export_size(self) -> int:
        return self.server.db.meta()["total_blocks"] * config.BLOCK_SIZE

    def _export_info_payload(self) -> bytes:
        return struct.pack(">HQH", NBD_INFO_EXPORT, self._export_size(), TRANSMISSION_FLAGS)

    def _block_size_payload(self) -> bytes:
        # NBD_INFO_BLOCK_SIZE: min / preferred / max，均为 32 位。
        return struct.pack(
            ">HIII",
            NBD_INFO_BLOCK_SIZE,
            config.SECTOR_SIZE,
            config.BLOCK_SIZE,
            config.MAX_TRANSFER,
        )

    def _negotiate(self, sock: socket.socket) -> bool:
        # 服务端先发问候：magic + IHAVEOPT + 握手 flags（随后客户端才回问候）。
        _send_all(
            sock,
            struct.pack(
                ">QQH", NBDMAGIC, IHAVEOPT, NBD_FLAG_FIXED_NEWSTYLE | NBD_FLAG_NO_ZEROES
            ),
        )
        # fixed newstyle：客户端只回 4 字节 flags，随后直接是选项请求
        # （源码里旧式握手才在 flags 前有 magic）。
        client_flags = struct.unpack(">I", _recv_exact(sock, 4))[0]
        if not client_flags & NBD_FLAG_C_FIXED_NEWSTYLE:
            return False  # 只支持 fixed newstyle。
        no_zeroes = bool(client_flags & NBD_FLAG_C_NO_ZEROES)
        while True:
            try:
                header = _recv_exact(sock, 16)
            except _Disconnect:
                return False
            magic, option, length = struct.unpack(">QII", header)
            if magic != IHAVEOPT:
                return False
            if length > _MAX_OPTION_PAYLOAD:
                self._send_option_reply(sock, option, NBD_REP_ERR_TOO_BIG)
                return False
            payload = _recv_exact(sock, length)

            if option == NBD_OPT_EXPORT_NAME:
                name = payload.decode("utf-8", "replace")
                if name not in ("", "disk"):
                    # EXPORT_NAME 没有错误回复机制，只能直接关闭连接。
                    return False
                reply = struct.pack(">QH", self._export_size(), TRANSMISSION_FLAGS)
                if not no_zeroes:
                    reply += b"\x00" * 124
                _send_all(sock, reply)
                return True

            if option == NBD_OPT_ABORT:
                self._send_option_reply(sock, option, NBD_REP_ACK)
                return False

            if option == NBD_OPT_LIST:
                # NBD_REP_SERVER 负载：4 字节名字长度 + 名字。
                entry = b"disk"
                self._send_option_reply(
                    sock, option, NBD_REP_SERVER, struct.pack(">I", len(entry)) + entry
                )
                self._send_option_reply(sock, option, NBD_REP_ACK)
                continue

            if option in (NBD_OPT_INFO, NBD_OPT_GO):
                if len(payload) < 4:
                    self._send_option_reply(sock, option, NBD_REP_ERR_INVALID)
                    continue
                name_len = struct.unpack(">I", payload[:4])[0]
                if 4 + name_len + 2 > len(payload):
                    self._send_option_reply(sock, option, NBD_REP_ERR_INVALID)
                    continue
                name = payload[4:4 + name_len].decode("utf-8", "replace")
                if name not in ("", "disk"):
                    self._send_option_reply(sock, option, NBD_REP_ERR_UNKNOWN)
                    continue
                rest = payload[4 + name_len:]
                requested = set()
                if len(rest) >= 2:
                    n = struct.unpack(">H", rest[:2])[0]
                    body = rest[2:]
                    for i in range(min(n, len(body) // 2)):
                        requested.add(struct.unpack(">H", body[2 * i:2 * i + 2])[0])

                self._send_option_reply(sock, option, NBD_REP_INFO, self._export_info_payload())
                if not requested or NBD_INFO_BLOCK_SIZE in requested:
                    self._send_option_reply(
                        sock, option, NBD_REP_INFO, self._block_size_payload()
                    )
                if NBD_INFO_NAME in requested:
                    info = struct.pack(">H", NBD_INFO_NAME) + b"disk"
                    self._send_option_reply(sock, option, NBD_REP_INFO, info)
                if NBD_INFO_DESCRIPTION in requested:
                    info = struct.pack(">H", NBD_INFO_DESCRIPTION) + "单盘增量备份导出的虚拟磁盘".encode()
                    self._send_option_reply(sock, option, NBD_REP_INFO, info)
                self._send_option_reply(sock, option, NBD_REP_ACK)
                if option == NBD_OPT_GO:
                    return True
                continue

            if option == NBD_OPT_STRUCTURED_REPLY:
                # 不实现结构化回复；客户端会退回简单回复。
                self._send_option_reply(sock, option, NBD_REP_ERR_UNSUP)
                continue

            self._send_option_reply(sock, option, NBD_REP_ERR_UNSUP)

    # ------------------------------------------------------------ 传输
    def _send_simple_reply(
        self, sock: socket.socket, handle: int, error: int, data: bytes = b""
    ) -> None:
        _send_all(sock, struct.pack(">IIQ", SIMPLE_REPLY_MAGIC, error, handle) + data)

    def _transmission(self, sock: socket.socket) -> None:
        db: BackupDB = self.server.db
        while True:
            try:
                header = _recv_exact(sock, 28)
            except _Disconnect:
                return
            magic, flags, cmd, handle, offset, length = struct.unpack(">IHHQQI", header)
            if magic != REQUEST_MAGIC:
                return

            if cmd == NBD_CMD_DISC:
                return

            if cmd == NBD_CMD_READ:
                if length > config.MAX_TRANSFER:
                    self._send_simple_reply(sock, handle, NBD_EINVAL)
                    continue
                try:
                    data = db.read_range(offset, length)
                except BackupError:
                    self._send_simple_reply(sock, handle, NBD_EINVAL)
                    continue
                except Exception:
                    self._send_simple_reply(sock, handle, NBD_EIO)
                    continue
                self._send_simple_reply(sock, handle, 0, data)
                continue

            if cmd == NBD_CMD_WRITE:
                # 关键：先把整段数据收齐，收不齐就断开，绝不写入盘面。
                if length > _MAX_WRITE_DRAIN:
                    return
                try:
                    payload = _recv_exact(sock, length)
                except _Disconnect:
                    return  # 未收齐 -> 本请求不生效。
                try:
                    db.write_range(offset, payload)
                    if flags & NBD_CMD_FLAG_FUA:
                        db.flush()
                    error = 0
                except BackupError:
                    error = NBD_EINVAL
                except Exception:
                    error = NBD_EIO
                self._send_simple_reply(sock, handle, error)
                continue

            if cmd == NBD_CMD_FLUSH:
                try:
                    db.flush()
                    error = 0
                except Exception:
                    error = NBD_EIO
                self._send_simple_reply(sock, handle, error)
                continue

            # 未广告的命令（TRIM / WRITE_ZEROES / CACHE 等）一律拒绝。
            self._send_simple_reply(sock, handle, NBD_ENOTSUP)


class _NBDTCPServer(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True
    request_queue_size = 64

    def __init__(self, address: tuple[str, int], db: BackupDB):
        self.db = db
        super().__init__(address, _Handler)


class NBDExportServer:
    """把 BackupDB 作为标准 NBD 盘导出。端口传 0 时由系统分配。"""

    def __init__(self, db: BackupDB, host: str = "0.0.0.0", port: int = 10809):
        self.db = db
        self._server = _NBDTCPServer((host, port), db)
        bound_host, bound_port = self._server.server_address[:2]
        self.host = bound_host
        self.port = bound_port
        self._thread: Optional[threading.Thread] = None

    def start(self) -> "NBDExportServer":
        self._thread = threading.Thread(
            target=self._server.serve_forever, name="nbd-server", daemon=True
        )
        self._thread.start()
        return self

    def stop(self) -> None:
        self._server.shutdown()
        self._server.server_close()
        if self._thread is not None:
            self._thread.join(timeout=5)
            self._thread = None

    def info(self) -> dict:
        return {
            "enabled": True,
            "listen_host": self.host,
            "listen_port": self.port,
            "export_name": "disk",
            "size_bytes": self.db.meta()["total_blocks"] * config.BLOCK_SIZE,
            "sector_size": config.SECTOR_SIZE,
            "max_transfer_bytes": config.MAX_TRANSFER,
            "commands": ["READ", "WRITE", "FLUSH"],
        }
