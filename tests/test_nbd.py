"""NBD 导出端到端自测：真实 TCP 连接 + 裸协议客户端，不依赖 qemu。

运行: python3 -m unittest tests.test_nbd -v

覆盖:
  1. fixed newstyle 握手（LIST / INFO / GO / EXPORT_NAME）、初始全零读
  2. 512 字节对齐、单次 1 MiB 上限、越界/未对齐/超大请求报 EINVAL
  3. 写入后经 HTTP 盘面可见；跨 4 KiB 块的一次写入整体生效
  4. 同一块不同扇区并发写，两次成功写入都保留
  5. 写数据未收齐即断线：盘面与备份进度均不变
  6. 等待 NBD 写数据期间，HTTP 写盘 / 开备照常
  7. 开备期间 NBD 写盘：取块仍给开轮时刻内容，确认后计入下轮增量
  8. FLUSH 成功、TRIM 返回 ENOTSUP、重启后写入仍可读
"""

from __future__ import annotations

import os
import socket
import struct
import tempfile
import threading
import time
import unittest
from app.db import CONFIRMED, BackupDB
from app.nbd import NBDExportServer

NBDMAGIC = 0x4E42444D41474943
IHAVEOPT = 0x49484156454F5054
OPTION_REPLY_MAGIC = 0x0003E889045565A9
REQUEST_MAGIC = 0x25609513
SIMPLE_REPLY_MAGIC = 0x67446698

NBD_OPT_EXPORT_NAME = 1
NBD_OPT_ABORT = 2
NBD_OPT_LIST = 3
NBD_OPT_INFO = 6
NBD_OPT_GO = 7
NBD_OPT_STRUCTURED_REPLY = 8

NBD_REP_ACK = 1
NBD_REP_SERVER = 2
NBD_REP_INFO = 3
NBD_REP_ERR_UNSUP = 0x80000001

NBD_CMD_READ = 0
NBD_CMD_WRITE = 1
NBD_CMD_DISC = 2
NBD_CMD_FLUSH = 3
NBD_CMD_TRIM = 4

EINVAL = 22
ENOTSUP = 95


class NBDClient:
    """最小 NBD 客户端，用于精确控制协议层行为（含半截写入断线）。"""

    def __init__(self, host: str, port: int, timeout: float = 5.0):
        self.sock = socket.create_connection((host, port), timeout=timeout)
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.info = self.handshake()

    # ------------------------------------------------------------- 底层
    def recv_exact(self, n: int) -> bytes:
        buf = bytearray()
        while len(buf) < n:
            chunk = self.sock.recv(n - len(buf))
            if not chunk:
                raise ConnectionError("nbd peer closed")
            buf += chunk
        return bytes(buf)

    def send(self, data: bytes) -> None:
        self.sock.sendall(data)

    # ------------------------------------------------------------- 握手
    def handshake(self, structured: bool = False, export: str = "disk") -> dict:
        magic, opt_magic, server_flags = struct.unpack(
            ">QQH", self.recv_exact(18)
        )
        assert magic == NBDMAGIC and opt_magic == IHAVEOPT
        self.server_flags = server_flags
        flags = 0x1 | 0x2  # FIXED_NEWSTYLE | NO_ZEROES
        self.send(struct.pack(">I", flags))
        result = {"server_flags": server_flags}

        if structured:
            self.send(struct.pack(">QII", IHAVEOPT, NBD_OPT_STRUCTURED_REPLY, 0))
            replies = self.read_option_replies(NBD_OPT_STRUCTURED_REPLY)
            result["structured"] = replies

        payload = struct.pack(">I", len(export)) + export.encode() + struct.pack(">H", 2)
        payload += struct.pack(">HH", 0, 3)  # 请求 INFO_EXPORT 与 INFO_BLOCK_SIZE
        self.send(struct.pack(">QII", IHAVEOPT, NBD_OPT_GO, len(payload)) + payload)
        replies = self.read_option_replies(NBD_OPT_GO)
        result["go"] = replies
        for reply_type, body in replies:
            if reply_type == NBD_REP_INFO and len(body) >= 2:
                info_type = struct.unpack(">H", body[:2])[0]
                if info_type == 0:
                    size, tflags = struct.unpack(">QH", body[2:12])
                    result["size"] = size
                    result["transmission_flags"] = tflags
                elif info_type == 3:
                    result["block_sizes"] = struct.unpack(">III", body[2:14])
        return result

    def read_option_replies(self, option: int) -> list[tuple[int, bytes]]:
        replies = []
        while True:
            hdr = self.recv_exact(20)
            magic, opt, reply_type, length = struct.unpack(">QIII", hdr)
            assert magic == OPTION_REPLY_MAGIC and opt == option, (hex(magic), opt)
            body = self.recv_exact(length) if length else b""
            replies.append((reply_type, body))
            if reply_type == NBD_REP_ACK or reply_type >= 0x80000000:
                return replies

    def list_exports(self) -> list[str]:
        self.send(struct.pack(">QII", IHAVEOPT, NBD_OPT_LIST, 0))
        names = []
        for reply_type, body in self.read_option_replies(NBD_OPT_LIST):
            if reply_type == NBD_REP_SERVER:
                (n,) = struct.unpack(">I", body[:4])
                names.append(body[4:4 + n].decode())
        return names

    # ------------------------------------------------------------- 传输
    def send_request(self, cmd: int, offset: int, length: int,
                     payload: bytes = b"", flags: int = 0) -> int:
        handle = int(time.monotonic_ns() & 0xFFFFFFFF)
        self.send(
            struct.pack(">IHHQQI", REQUEST_MAGIC, flags, cmd, handle, offset, length)
            + payload
        )
        magic, error, echoed = struct.unpack(">IIQ", self.recv_exact(16))
        assert magic == SIMPLE_REPLY_MAGIC and echoed == handle
        return error

    def read(self, offset: int, length: int) -> bytes:
        handle = int(time.monotonic_ns() & 0xFFFFFFFF)
        self.send(struct.pack(">IHHQQI", REQUEST_MAGIC, 0, NBD_CMD_READ, handle, offset, length))
        magic, error, echoed = struct.unpack(">IIQ", self.recv_exact(16))
        assert magic == SIMPLE_REPLY_MAGIC and echoed == handle
        if error:
            raise RuntimeError(f"NBD read error {error}")
        return self.recv_exact(length)

    def write(self, offset: int, data: bytes, flags: int = 0) -> int:
        return self.send_request(NBD_CMD_WRITE, offset, len(data), data, flags)

    def flush(self) -> int:
        return self.send_request(NBD_CMD_FLUSH, 0, 0)

    def send_write_header_only(self, offset: int, length: int) -> None:
        """只发写请求头，不发数据（模拟客户端卡在发数据阶段）。"""
        self.send(
            struct.pack(">IHHQQI", REQUEST_MAGIC, 0, NBD_CMD_WRITE, 7, offset, length)
        )

    def close(self) -> None:
        try:
            self.sock.close()
        except OSError:
            pass


class NBDTestBase(unittest.TestCase):
    TOTAL = 512  # 2 MiB 盘，足以覆盖单次 1 MiB 请求

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.db_path = os.path.join(self.tmp.name, "test.db")
        self.db = BackupDB(path=self.db_path, total=self.TOTAL)
        self.server = NBDExportServer(self.db, "127.0.0.1", 0).start()
        self.clients: list[NBDClient] = []

    def tearDown(self) -> None:
        for client in self.clients:
            client.close()
        self.server.stop()
        self.db.close()
        self.tmp.cleanup()

    def client(self, **kwargs) -> NBDClient:
        c = NBDClient("127.0.0.1", self.server.port, **kwargs)
        self.clients.append(c)
        return c

    def stored_blocks(self) -> dict[int, bytes]:
        return {
            row["block_no"]: row["data"]
            for row in self.db.conn.execute("SELECT block_no, data FROM disk_blocks")
        }

    def round_writes(self, round_id: int) -> list[int]:
        return [
            r["block_no"]
            for r in self.db.conn.execute(
                "SELECT block_no FROM round_writes WHERE round_id=?", (round_id,)
            )
        ]


class HandshakeTests(NBDTestBase):
    def test_greeting_and_info(self):
        c = self.client()
        self.assertEqual(c.server_flags & 1, 1)  # FIXED_NEWSTYLE
        info = c.info
        self.assertEqual(info["size"], self.TOTAL * 4096)
        self.assertEqual(info["block_sizes"], (512, 4096, 1024 * 1024))
        flags = info["transmission_flags"]
        self.assertTrue(flags & (1 << 0))  # HAS_FLAGS
        self.assertTrue(flags & (1 << 2))  # SEND_FLUSH

    def test_structured_reply_unsupported_then_go(self):
        c = NBDClient.__new__(NBDClient)
        c.sock = socket.create_connection(("127.0.0.1", self.server.port), timeout=5)
        c.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.clients.append(c)
        greeting = struct.unpack(">QQH", c.recv_exact(18))
        c.send(struct.pack(">I", 3))
        c.send(struct.pack(">QII", IHAVEOPT, NBD_OPT_STRUCTURED_REPLY, 0))
        replies = c.read_option_replies(NBD_OPT_STRUCTURED_REPLY)
        self.assertEqual(replies[0][0], NBD_REP_ERR_UNSUP)
        # 继续 GO 仍然成功
        name = b"disk"
        payload = struct.pack(">I", len(name)) + name + struct.pack(">H", 0)
        c.send(struct.pack(">QII", IHAVEOPT, NBD_OPT_GO, len(payload)) + payload)
        replies = c.read_option_replies(NBD_OPT_GO)
        self.assertEqual(replies[-1][0], NBD_REP_ACK)

    def test_list_exports(self):
        c = NBDClient.__new__(NBDClient)
        c.sock = socket.create_connection(("127.0.0.1", self.server.port), timeout=5)
        c.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.clients.append(c)
        c.recv_exact(18)
        c.send(struct.pack(">I", 3))
        self.assertEqual(c.list_exports(), ["disk"])
        # LIST 后仍可 GO
        name = b"disk"
        payload = struct.pack(">I", len(name)) + name + struct.pack(">H", 0)
        c.send(struct.pack(">QII", IHAVEOPT, NBD_OPT_GO, len(payload)) + payload)
        self.assertEqual(c.read_option_replies(NBD_OPT_GO)[-1][0], NBD_REP_ACK)

    def test_initial_disk_is_zero(self):
        c = self.client()
        self.assertEqual(c.read(0, 512), b"\x00" * 512)
        self.assertEqual(c.read((self.TOTAL - 1) * 4096, 4096), b"\x00" * 4096)

    def test_export_name_option(self):
        c = NBDClient.__new__(NBDClient)
        c.sock = socket.create_connection(("127.0.0.1", self.server.port), timeout=5)
        c.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.clients.append(c)
        c.recv_exact(18)
        c.send(struct.pack(">I", 3 | 4))  # NO_ZEROES
        name = b"disk"
        c.send(struct.pack(">QII", IHAVEOPT, NBD_OPT_EXPORT_NAME, len(name)) + name)
        size, flags = struct.unpack(">QH", c.recv_exact(10))
        self.assertEqual(size, self.TOTAL * 4096)
        self.assertTrue(flags & (1 << 2))
        # NO_ZEROES 生效：后面应紧跟传输层回复而不是 124 字节零
        self.assertEqual(c.read(0, 512), b"\x00" * 512)


class ReadWriteTests(NBDTestBase):
    def test_write_read_roundtrip(self):
        c = self.client()
        payload = bytes(range(256)) * 2
        self.assertEqual(c.write(512, payload), 0)
        self.assertEqual(c.read(512, 512), payload)
        self.assertEqual(c.read(0, 512), b"\x00" * 512)
        self.assertEqual(c.flush(), 0)

    def test_alignment_and_limits(self):
        c = self.client()
        self.assertEqual(c.send_request(NBD_CMD_READ, 1, 512), EINVAL)
        self.assertEqual(c.send_request(NBD_CMD_READ, 0, 100), EINVAL)
        self.assertEqual(c.send_request(NBD_CMD_READ, 0, 1024 * 1024 + 512), EINVAL)
        self.assertEqual(c.write(1, b"\xAA" * 512), EINVAL)
        self.assertEqual(c.write(0, b"\xAA" * 100), EINVAL)
        self.assertEqual(c.write(0, b"\x00" * (1024 * 1024 + 512)), EINVAL)
        self.assertEqual(
            c.send_request(NBD_CMD_READ, self.TOTAL * 4096, 512), EINVAL
        )
        # 合法边界：1 MiB 整
        self.assertEqual(c.write(0, b"\x5A" * (1024 * 1024)), 0)
        self.assertEqual(c.read(0, 1024 * 1024), b"\x5A" * (1024 * 1024))

    def test_write_visible_in_http_surface(self):
        c = self.client()
        c.write(4096, b"\x77" * 4096)
        self.assertEqual(self.db.read_block(1), b"\x77" * 4096)
        self.assertEqual(self.db.dirty_count(), 1)

    def test_cross_block_write_is_atomic_single_request(self):
        c = self.client()
        c.write(0, b"\x10" * 4096)            # 块0
        c.write(4096, b"\x20" * 4096)         # 块1
        # 一次写从块0中间跨到块1中间：4096 字节 @ 2048
        self.assertEqual(c.write(2048, b"\x33" * 4096), 0)
        block0 = c.read(0, 4096)
        block1 = c.read(4096, 4096)
        # 块0 = 前 2048 个 0x10 + 后 2048 个 0x33
        self.assertEqual(block0, b"\x10" * 2048 + b"\x33" * 2048)
        # 块1 = 前 2048 个 0x33 + 后 2048 个 0x20
        self.assertEqual(block1, b"\x33" * 2048 + b"\x20" * 2048)
        # 两个块都在脏集中
        self.assertEqual(self.db.dirty_count(), 2)

    def test_concurrent_writes_to_different_sectors_both_preserved(self):
        """同一块的两个扇区被并发写：最终两块扇区都保留各自写入。"""
        c = self.client()
        c.write(0, b"\x00" * 4096)
        errors: list[Exception] = []

        def hammer(client: NBDClient, offset: int, fill: int) -> None:
            try:
                for _ in range(200):
                    err = client.write(offset, bytes([fill]) * 512)
                    if err:
                        raise RuntimeError(f"write error {err}")
            except Exception as exc:  # pragma: no cover
                errors.append(exc)

        c1 = self.client()
        c2 = self.client()
        t1 = threading.Thread(target=hammer, args=(c1, 0, 0xAA))
        t2 = threading.Thread(target=hammer, args=(c2, 512, 0xBB))
        t1.start(); t2.start(); t1.join(); t2.join()
        self.assertEqual(errors, [])
        block = c.read(0, 4096)
        self.assertEqual(block[0:512], b"\xAA" * 512)
        self.assertEqual(block[512:1024], b"\xBB" * 512)
        self.assertEqual(block[1024:], b"\x00" * 3072)

    def test_concurrent_same_sector_last_writer_wins_no_torn_data(self):
        c = self.client()
        c.write(0, b"\x00" * 4096)

        def hammer(client: NBDClient, fill: int) -> None:
            for _ in range(100):
                assert client.write(0, bytes([fill]) * 512) == 0

        t1 = threading.Thread(target=hammer, args=(self.client(), 0x11))
        t2 = threading.Thread(target=hammer, args=(self.client(), 0x22))
        t1.start(); t2.start(); t1.join(); t2.join()
        first = c.read(0, 512)
        self.assertIn(first, (b"\x11" * 512, b"\x22" * 512))


class DisconnectTests(NBDTestBase):
    def test_disconnect_before_payload_leaves_disk_untouched(self):
        c = self.client()
        c.write(0, b"\x42" * 4096)
        before = self.stored_blocks()
        dirty_before = self.db.dirty_count()

        # 只发请求头，声明 4096 字节数据，然后立刻断开。
        c.send_write_header_only(0, 4096)
        time.sleep(0.2)
        c.close()

        # 等待服务端处理完半截连接。
        time.sleep(0.3)
        self.assertEqual(self.stored_blocks(), before)
        self.assertEqual(self.db.dirty_count(), dirty_before)

    def test_disconnect_after_partial_payload_leaves_disk_untouched(self):
        c = self.client()
        c.write(0, b"\x42" * 4096)
        before = self.stored_blocks()
        dirty_before = self.db.dirty_count()

        c.send_write_header_only(0, 4096)
        c.send(b"\x99" * 2048)  # 只发一半数据
        time.sleep(0.2)
        c.close()
        time.sleep(0.3)
        self.assertEqual(self.stored_blocks(), before)
        self.assertEqual(self.db.dirty_count(), dirty_before)

    def test_disconnect_mid_write_does_not_touch_open_round(self):
        self.db.write_block(0, b"\x10" * 4096)
        rid = self.db.open_round()["round_id"]
        self.assertEqual(self.round_writes(rid), [])

        c = self.client()
        c.send_write_header_only(0, 4096)
        c.send(b"\x01" * 1024)
        time.sleep(0.2)
        c.close()
        time.sleep(0.3)

        self.assertEqual(self.round_writes(rid), [])
        # 盘面仍是开轮前的内容，读数不看留存
        self.assertEqual(self.db.read_block(0), b"\x10" * 4096)
        self.assertEqual(self.db.fetch_blocks(rid, [0])[0]["data"], b"\x10" * 4096)


class NonBlockingTests(NBDTestBase):
    def test_http_and_backup_work_while_nbd_write_payload_pending(self):
        """NBD 客户端卡在发送写数据时，HTTP 写盘和开备不被阻塞。"""
        from starlette.testclient import TestClient

        from app.main import create_app

        app = create_app(self.db)
        with TestClient(app) as http:
            c = self.client()
            c.send_write_header_only(0, 4096)  # 发头，不发数据

            started = time.monotonic()
            r = http.put("/disk/blocks/3", content=b"\x33" * 4096)
            open_resp = http.post("/backup/rounds")
            elapsed = time.monotonic() - started
            self.assertEqual(r.status_code, 200)
            self.assertEqual(open_resp.status_code, 201)
            self.assertLess(elapsed, 2.0, "NBD 半截写不应阻塞 HTTP 写盘/开备")
            self.assertEqual(http.get("/disk/blocks/3").content, b"\x33" * 4096)
            c.close()

            # 半截写始终没有落盘
            self.assertEqual(self.db.read_block(0), b"\x00" * 4096)
            http.post(f"/backup/rounds/{open_resp.json()['round_id']}/abandon")

    def test_nbd_write_completes_while_http_round_open(self):
        """HTTP 开备后 NBD 继续写：写成功且本轮取块仍是开轮时刻内容。"""
        from starlette.testclient import TestClient

        from app.main import create_app

        app = create_app(self.db)
        with TestClient(app) as http:
            c = self.client()
            c.write(0, b"\x01" * 4096)
            rid = http.post("/backup/rounds").json()["round_id"]
            self.assertEqual(c.write(0, b"\x02" * 4096), 0)
            body = http.post(
                f"/backup/rounds/{rid}/fetch", json={"block_nos": [0]}
            ).json()
            import base64

            self.assertEqual(
                base64.b64decode(body["blocks"][0]["data_base64"]), b"\x01" * 4096
            )
            # 当前 NBD 读到的是新值
            self.assertEqual(c.read(0, 512), b"\x02" * 512)
            http.post(f"/backup/rounds/{rid}/confirm")


class BackupIntegrationTests(NBDTestBase):
    def test_open_round_snapshot_via_nbd_cow(self):
        c = self.client()
        c.write(0, b"\xA1" * 4096)  # 块0 开轮前
        rid = self.db.open_round()["round_id"]
        self.assertEqual(self.db.list_round_blocks(rid, 0, 100)["blocks"], [
            {"block_no": 0, "fetched": False}
        ])

        # 开轮期间通过 NBD 覆盖块0、并写轮外新块1
        c.write(0, b"\xDD" * 4096)
        c.write(4096, b"\xE1" * 4096)

        # 取块仍是开轮时刻内容
        fetched = self.db.fetch_blocks(rid, [0])[0]["data"]
        self.assertEqual(fetched, b"\xA1" * 4096)
        # 当前盘面已是新值
        self.assertEqual(self.db.read_block(0), b"\xDD" * 4096)
        self.assertEqual(self.db.read_block(1), b"\xE1" * 4096)

        confirm = self.db.confirm_round(rid)
        self.assertTrue(confirm["baseline_advanced"])
        self.assertEqual(confirm["dirty_blocks_for_next_round"], 2)
        rid2 = self.db.open_round()["round_id"]
        self.assertEqual(
            sorted(b["block_no"] for b in self.db.list_round_blocks(rid2, 0, 100)["blocks"]),
            [0, 1],
        )
        got = {r["block_no"]: r["data"] for r in self.db.fetch_blocks(rid2, [0, 1])}
        self.assertEqual(got[0], b"\xDD" * 4096)
        self.assertEqual(got[1], b"\xE1" * 4096)
        self.assertEqual(self.db.confirm_round(rid2)["state"], CONFIRMED)

    def test_multiblock_nbd_write_retains_each_block_once(self):
        c = self.client()
        for no in range(4):
            c.write(no * 4096, bytes([no + 1]) * 4096)
        rid = self.db.open_round()["round_id"]
        # 一次跨 4 块的写
        c.write(0, b"\xFF" * (4 * 4096))
        retained = self.db.conn.execute(
            "SELECT COUNT(*) c FROM retained WHERE round_id=?", (rid,)
        ).fetchone()["c"]
        self.assertEqual(retained, 4)
        # 再写一次不会产生第二份
        c.write(0, b"\xEE" * (4 * 4096))
        retained = self.db.conn.execute(
            "SELECT COUNT(*) c FROM retained WHERE round_id=?", (rid,)
        ).fetchone()["c"]
        self.assertEqual(retained, 4)
        for no in range(4):
            self.assertEqual(
                self.db.fetch_blocks(rid, [no])[0]["data"], bytes([no + 1]) * 4096
            )


class FlushAndPersistenceTests(NBDTestBase):
    def test_flush_and_trim(self):
        c = self.client()
        self.assertEqual(c.flush(), 0)
        self.assertEqual(c.send_request(NBD_CMD_TRIM, 0, 512), ENOTSUP)
        # 未支持命令后连接仍可用
        self.assertEqual(c.read(0, 512), b"\x00" * 512)

    def test_successful_write_survives_restart(self):
        c = self.client()
        c.write(8192, b"\xC7" * 4096)
        c.flush()
        self.db.close()

        db2 = BackupDB(path=self.db_path, total=self.TOTAL)
        try:
            self.assertEqual(db2.read_block(2), b"\xC7" * 4096)
            # 脏集同样持久化
            self.assertEqual(db2.dirty_count(), 1)
        finally:
            db2.close()
        # 让 tearDown 不再重复关闭旧连接
        self.db = BackupDB(path=self.db_path, total=self.TOTAL)


class SharedSurfaceTests(NBDTestBase):
    """HTTP API 与 NBD 必须读写同一份盘面。"""

    def test_http_write_readable_via_nbd_and_vice_versa(self):
        from starlette.testclient import TestClient

        from app.main import create_app

        app = create_app(self.db)
        with TestClient(app) as http:
            # HTTP 写 -> NBD 读
            r = http.put("/disk/blocks/5", content=b"\x55" * 4096)
            self.assertEqual(r.status_code, 200)
            c = self.client()
            self.assertEqual(c.read(5 * 4096, 4096), b"\x55" * 4096)

            # NBD 写 -> HTTP 读
            c.write(6 * 4096, b"\x66" * 4096)
            r = http.get("/disk/blocks/6")
            self.assertEqual(r.status_code, 200)
            self.assertEqual(r.content, b"\x66" * 4096)

            # NBD 写产生的脏块能被 HTTP 开备看到
            rid = http.post("/backup/rounds").json()["round_id"]
            blocks = http.get(
                f"/backup/rounds/{rid}/blocks", params={"limit": 100}
            ).json()["blocks"]
            self.assertEqual(sorted(b["block_no"] for b in blocks), [5, 6])
            http.post(f"/backup/rounds/{rid}/confirm")

    def test_nbd_multisector_write_then_http_fetch_round(self):
        from starlette.testclient import TestClient

        from app.main import create_app

        app = create_app(self.db)
        with TestClient(app) as http:
            c = self.client()
            # NBD 在块7内写两个不同 512 字节扇区（中间留零）
            c.write(7 * 4096, b"\xA0" * 512)
            c.write(7 * 4096 + 3072, b"\xB0" * 512)
            expected = (
                b"\xA0" * 512 + b"\x00" * 2560 + b"\xB0" * 512 + b"\x00" * 512
            )
            self.assertEqual(self.db.read_block(7), expected)

            rid = http.post("/backup/rounds").json()["round_id"]
            fetched = http.post(
                f"/backup/rounds/{rid}/fetch", json={"block_nos": [7]}
            ).json()
            import base64

            data = base64.b64decode(fetched["blocks"][0]["data_base64"])
            self.assertEqual(data, expected)
            self.assertEqual(http.post(f"/backup/rounds/{rid}/confirm").status_code, 200)


if __name__ == "__main__":
    unittest.main(verbosity=2)
