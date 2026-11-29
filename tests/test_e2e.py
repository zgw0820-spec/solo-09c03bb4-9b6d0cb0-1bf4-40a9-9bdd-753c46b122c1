"""端到端自测：不依赖外部进程，httpx ASGI 直连 FastAPI。

运行: python3 -m unittest tests.test_e2e -v
覆盖:
  1. 初始全零盘面 / 首轮从零盘面算起
  2. 写盘脏集、开轮只快照块号
  3. 取块期间并发写盘 + COW 每块仅一份旧内容 + 还原=开轮时刻盘面
  4. 分次取块、未取完禁止确认、确认后基准推进、开轮后写入留给下轮
  5. 放弃语义：基准不动、已放弃轮次不可再确认/取数、重开仍按原基准
  6. 重启恢复：未确认轮次自动放弃，盘面无损
  7. 参数校验、单轮互斥、零块删行
"""

from __future__ import annotations

import base64
import os
import tempfile
import threading
import unittest
import warnings

warnings.filterwarnings(
    "ignore", message="Using `httpx` with `starlette.testclient` is deprecated"
)

from starlette.testclient import TestClient

from app.config import BLOCK_SIZE
from app.db import ABANDONED, CONFIRMED, BackupDB
from app.main import create_app


def blk(fill: int) -> bytes:
    return bytes([fill]) * BLOCK_SIZE


class BackupTestBase(unittest.TestCase):
    TOTAL = 64

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.db_path = os.path.join(self.tmp.name, "test.db")
        self.db = BackupDB(path=self.db_path, total=self.TOTAL)
        self.app = create_app(self.db)
        self.client = TestClient(self.app)

    def tearDown(self) -> None:
        self.client.close()
        self.db.close()
        self.tmp.cleanup()

    # ---------------------------------------------------------- 辅助
    def write(self, no: int, data: bytes) -> httpx.Response:
        return self.client.put(f"/disk/blocks/{no}", content=data)

    def open_round(self) -> int:
        r = self.client.post("/backup/rounds")
        self.assertEqual(r.status_code, 201, r.text)
        return r.json()["round_id"]

    def list_all(self, rid: int) -> list[int]:
        r = self.client.get(f"/backup/rounds/{rid}/blocks", params={"limit": 1000})
        self.assertEqual(r.status_code, 200, r.text)
        return [b["block_no"] for b in r.json()["blocks"]]

    def fetch(self, rid: int, nos: list[int]) -> dict[int, bytes]:
        r = self.client.post(f"/backup/rounds/{rid}/fetch", json={"block_nos": nos})
        self.assertEqual(r.status_code, 200, r.text)
        return {
            item["block_no"]: base64.b64decode(item["data_base64"])
            for item in r.json()["blocks"]
        }

    def snapshot_disk(self) -> dict[int, bytes]:
        snap = {}
        for no in range(self.TOTAL):
            data = self.db.read_block(no)
            if data != b"\x00" * BLOCK_SIZE:
                snap[no] = data
        return snap


class InitialStateTests(BackupTestBase):
    def test_initial_disk_all_zero(self):
        info = self.client.get("/disk/info").json()
        self.assertEqual(info["total_blocks"], self.TOTAL)
        self.assertEqual(info["block_size"], BLOCK_SIZE)
        self.assertEqual(info["stored_nonzero_blocks"], 0)
        self.assertEqual(info["dirty_blocks_since_baseline"], 0)
        self.assertIsNone(info["open_round"])
        # 直接读块拿到 4096 字节零
        r = self.client.get("/disk/blocks/0")
        self.assertEqual(r.status_code, 200)
        self.assertEqual(r.content, b"\x00" * BLOCK_SIZE)

    def test_first_round_from_initial_surface(self):
        rid = self.open_round()
        self.assertEqual(self.list_all(rid), [])  # 首轮从零盘面算起，无脏块
        r = self.client.post(f"/backup/rounds/{rid}/confirm")
        self.assertEqual(r.status_code, 200, r.text)
        self.assertEqual(r.json()["state"], CONFIRMED)
        # 空轮确认后仍可正常开下一轮
        rid2 = self.open_round()
        self.assertEqual(self.list_all(rid2), [])
        self.client.post(f"/backup/rounds/{rid2}/confirm")


class WriteAndDirtyTests(BackupTestBase):
    def test_write_tracks_dirty_and_dedupes(self):
        self.assertEqual(self.write(1, blk(0x0A)).status_code, 200)
        self.write(1, blk(0x0B))  # 同块多次写，脏集只算一次
        self.write(2, blk(0x0C))
        info = self.client.get("/disk/info").json()
        self.assertEqual(info["dirty_blocks_since_baseline"], 2)
        self.assertEqual(info["stored_nonzero_blocks"], 2)
        self.assertEqual(self.db.read_block(1), blk(0x0B))

    def test_zero_write_deletes_row_but_keeps_dirty(self):
        self.write(3, blk(0x0F))
        self.assertEqual(self.client.get("/disk/info").json()["stored_nonzero_blocks"], 1)
        r = self.write(3, b"\x00" * BLOCK_SIZE)  # 清零
        self.assertEqual(r.status_code, 200)
        info = self.client.get("/disk/info").json()
        self.assertEqual(info["stored_nonzero_blocks"], 0)
        self.assertEqual(info["dirty_blocks_since_baseline"], 1)
        self.assertEqual(self.db.read_block(3), b"\x00" * BLOCK_SIZE)

    def test_validation(self):
        self.assertEqual(self.write(self.TOTAL, blk(0)).status_code, 400)
        self.assertEqual(self.write(-1, blk(0)).status_code, 400)
        self.assertEqual(self.write(0, b"short").status_code, 400)
        self.assertEqual(self.write(0, b"").status_code, 400)
        # 轮次不存在
        self.assertEqual(self.client.get("/backup/rounds/999").status_code, 404)
        self.assertEqual(self.client.post("/backup/rounds/999/confirm").status_code, 404)

    def test_only_one_open_round(self):
        self.open_round()
        r = self.client.post("/backup/rounds")
        self.assertEqual(r.status_code, 409)


class CowAndRestoreTests(BackupTestBase):
    def _prepare_round_start(self) -> tuple[int, dict[int, bytes]]:
        for no, fill in ((1, 0xA1), (2, 0xB2), (3, 0xC3)):
            self.write(no, blk(fill))
        snapshot = self.snapshot_disk()  # 本轮开始时的盘面
        rid = self.open_round()
        self.assertEqual(sorted(self.list_all(rid)), [1, 2, 3])
        return rid, snapshot

    def test_open_does_not_copy_data_blocks(self):
        for no, fill in ((1, 0xA1), (2, 0xB2)):
            self.write(no, blk(fill))
        rid = self.open_round()
        # 开轮只快照块号：retained 表必须为空，disk_blocks 行数不变
        with self.db.conn:
            retained = self.db.conn.execute(
                "SELECT COUNT(*) c FROM retained WHERE round_id=?", (rid,)
            ).fetchone()["c"]
            stored = self.db.conn.execute("SELECT COUNT(*) c FROM disk_blocks").fetchone()["c"]
        self.assertEqual(retained, 0)
        self.assertEqual(stored, 2)

    def test_fetch_during_writes_restores_round_start_surface(self):
        rid, snapshot = self._prepare_round_start()

        # 取块期间照常写盘：块2被反复覆盖、块1覆盖一次、新块4首次写入
        self.write(2, blk(0xDD))
        self.write(2, blk(0xEE))  # 多次覆盖
        self.write(1, blk(0xDF))
        self.write(4, blk(0xF4))  # 开轮后的新块，不属本轮

        # 每块最多留存一份旧内容
        with self.db.conn:
            n = self.db.conn.execute(
                "SELECT COUNT(*) c FROM retained WHERE round_id=?", (rid,)
            ).fetchone()["c"]
        self.assertEqual(n, 2)  # 只有块1、块2各一份

        # 分次取块
        part1 = self.fetch(rid, [2])
        part2 = self.fetch(rid, [1, 3])
        image = {**part1, **part2}  # 补到上一份（全零）镜像上

        # 还原结果必须等于本轮开始时的盘面，而不是当前盘面
        self.assertEqual(image, snapshot)
        self.assertEqual(image[2], blk(0xB2))   # COW 给的是旧内容
        self.assertNotIn(4, image)
        # 当前盘面确实已变化
        self.assertEqual(self.db.read_block(2), blk(0xEE))
        self.assertEqual(self.db.read_block(4), blk(0xF4))

        # 重复取同一块是幂等的，内容一致
        again = self.fetch(rid, [2])
        self.assertEqual(again[2], blk(0xB2))

        # 取不属于本轮的块 -> 404
        r = self.client.post(f"/backup/rounds/{rid}/fetch", json={"block_nos": [4]})
        self.assertEqual(r.status_code, 404)

    def test_fetch_validation(self):
        rid, _ = self._prepare_round_start()
        r = self.client.post(f"/backup/rounds/{rid}/fetch", json={"block_nos": []})
        self.assertEqual(r.status_code, 422)  # pydantic min_length
        r = self.client.post(f"/backup/rounds/{rid}/fetch", json={"block_nos": [1, 1]})
        self.assertEqual(r.status_code, 400)
        r = self.client.post(f"/backup/rounds/{rid}/fetch", json={"block_nos": [999]})
        self.assertEqual(r.status_code, 400)

    def test_concurrent_writes_while_fetching(self):
        """多线程并发写盘 + 取块：还原镜像仍须严格等于开轮时刻盘面。"""
        for no in range(10, 20):
            self.write(no, blk(0x10 + no))
        snapshot = self.snapshot_disk()
        rid = self.open_round()

        errors: list[Exception] = []

        def writer() -> None:
            try:
                for _ in range(50):
                    for no in range(10, 20):
                        self.write(no, blk((no * 7 + _) & 0xFF))
                    # 也写一些轮外新块
                    self.write(40 + (_ % 5), blk(0x77))
            except Exception as exc:  # pragma: no cover - 失败时记录
                errors.append(exc)

        def fetcher() -> None:
            try:
                members = self.list_all(rid)
                for i in range(0, len(members), 3):
                    self.fetch(rid, members[i:i + 3])
            except Exception as exc:  # pragma: no cover
                errors.append(exc)

        t1 = threading.Thread(target=writer)
        t2 = threading.Thread(target=fetcher)
        t1.start(); t2.start(); t1.join(); t2.join()
        self.assertEqual(errors, [])

        # 用 fetch 接口重建镜像（备份端视角）
        members = self.list_all(rid)
        image = dict(self.fetch(rid, members))
        self.assertEqual(image, snapshot)

        info = self.client.get("/disk/info").json()
        self.assertEqual(info["open_round"]["fetched"], info["open_round"]["blocks"])

    def test_confirm_requires_full_fetch_then_advances_baseline(self):
        rid, _ = self._prepare_round_start()
        self.write(2, blk(0xDD))  # 期间写块2
        self.write(4, blk(0xF4))  # 新块4

        # 未取完 -> 409
        self.fetch(rid, [1, 2])
        r = self.client.post(f"/backup/rounds/{rid}/confirm")
        self.assertEqual(r.status_code, 409)

        self.fetch(rid, [3])
        r = self.client.post(f"/backup/rounds/{rid}/confirm")
        self.assertEqual(r.status_code, 200, r.text)
        body = r.json()
        self.assertTrue(body["baseline_advanced"])
        # 下轮脏集 = 开轮期间写过的块（2 被覆盖、4 新增），块1/3 不在其中
        self.assertEqual(body["dirty_blocks_for_next_round"], 2)

        info = self.client.get("/disk/info").json()
        self.assertIsNone(info["open_round"])
        self.assertEqual(info["last_confirmed_round"]["id"], rid)

        rid2 = self.open_round()
        self.assertEqual(sorted(self.list_all(rid2)), [2, 4])

        # 第二轮取到的是当前盘面内容（块2 已是新值）
        data2 = self.fetch(rid2, [2, 4])
        self.assertEqual(data2[2], blk(0xDD))
        self.assertEqual(data2[4], blk(0xF4))
        self.client.post(f"/backup/rounds/{rid2}/confirm")

    def test_two_round_image_chain(self):
        """镜像链式还原：全零镜像 + 第1轮增量 = t1盘面；再补第2轮 = t2盘面。"""
        self.write(1, blk(0xA1)); self.write(2, blk(0xB2))
        t1 = self.snapshot_disk()

        r1 = self.open_round()
        image = dict(self.fetch(r1, self.list_all(r1)))
        self.client.post(f"/backup/rounds/{r1}/confirm")
        self.assertEqual(image, t1)

        # 第二轮：覆盖块2、新增块5
        self.write(2, blk(0xCC)); self.write(5, blk(0x55))
        t2 = self.snapshot_disk()
        r2 = self.open_round()
        delta = self.fetch(r2, self.list_all(r2))
        image.update(delta)  # 按块号补到上一份镜像
        self.client.post(f"/backup/rounds/{r2}/confirm")
        self.assertEqual(image, t2)
        self.assertEqual(sorted(delta), [2, 5])


class AbandonTests(BackupTestBase):
    def test_abandon_keeps_baseline_and_blocks_reopen(self):
        for no, fill in ((1, 0xA1), (2, 0xB2)):
            self.write(no, blk(fill))
        rid = self.open_round()
        self.fetch(rid, [1])  # 取了一半
        self.write(1, blk(0x99))  # 期间又有写入

        r = self.client.post(f"/backup/rounds/{rid}/abandon")
        self.assertEqual(r.status_code, 200)
        self.assertFalse(r.json()["baseline_advanced"])
        # 脏集原样保留（仍按原基准取数）
        self.assertEqual(self.client.get("/disk/info").json()["dirty_blocks_since_baseline"], 2)

        # 已放弃轮次不能再确认/取数/列举
        self.assertEqual(self.client.post(f"/backup/rounds/{rid}/confirm").status_code, 409)
        self.assertEqual(
            self.client.post(f"/backup/rounds/{rid}/fetch", json={"block_nos": [1]}).status_code,
            409,
        )
        self.assertEqual(self.client.get(f"/backup/rounds/{rid}/blocks").status_code, 409)
        self.assertEqual(self.client.get(f"/backup/rounds/{rid}").json()["state"], ABANDONED)
        # 留存数据已释放
        with self.db.conn:
            n = self.db.conn.execute(
                "SELECT COUNT(*) c FROM retained WHERE round_id=?", (rid,)
            ).fetchone()["c"]
        self.assertEqual(n, 0)

        # 重开一轮：块1、2 都还在，且块1给的是当前盘面值（原基准增量）
        rid2 = self.open_round()
        self.assertEqual(sorted(self.list_all(rid2)), [1, 2])
        data = self.fetch(rid2, [1, 2])
        self.assertEqual(data[1], blk(0x99))
        self.assertEqual(data[2], blk(0xB2))
        self.client.post(f"/backup/rounds/{rid2}/confirm")

    def test_abandon_merges_round_writes_into_dirty_set(self):
        """放弃后基准不变：开轮期间写过的块（含轮外新块）都必须留在脏集。"""
        self.write(1, blk(0xA1))
        rid = self.open_round()
        self.write(1, blk(0x99))  # 轮内块被覆盖
        self.write(9, blk(0x90))  # 轮外新块，最容易被漏备
        r = self.client.post(f"/backup/rounds/{rid}/abandon")
        self.assertEqual(r.status_code, 200)
        self.assertEqual(r.json()["dirty_blocks_kept"], 2)

        rid2 = self.open_round()
        nos = sorted(self.list_all(rid2))
        self.assertEqual(nos, [1, 9])  # 原基准增量，一个都不能少
        data = self.fetch(rid2, [1, 9])
        self.assertEqual(data[1], blk(0x99))  # 取当前盘面内容
        self.assertEqual(data[9], blk(0x90))
        self.client.post(f"/backup/rounds/{rid2}/confirm")

    def test_restart_abandon_also_merges_round_writes(self):
        """重启放弃路径同样不能漏掉开轮期间的写入。"""
        self.write(1, blk(0xA1))
        rid = self.open_round()
        self.write(1, blk(0x99))
        self.write(9, blk(0x90))
        self.db.close()

        db2 = BackupDB(path=self.db_path, total=self.TOTAL)
        dirty = sorted(
            r["block_no"]
            for r in db2.conn.execute("SELECT block_no FROM dirty_blocks").fetchall()
        )
        self.assertEqual(dirty, [1, 9])
        db2.close()

    def test_double_abandon_is_409(self):
        rid = self.open_round()
        self.client.post(f"/backup/rounds/{rid}/abandon")
        self.assertEqual(self.client.post(f"/backup/rounds/{rid}/abandon").status_code, 409)

    def test_confirm_then_abandon_is_409(self):
        self.write(1, blk(1))
        rid = self.open_round()
        self.fetch(rid, [1])
        self.assertEqual(self.client.post(f"/backup/rounds/{rid}/confirm").status_code, 200)
        self.assertEqual(self.client.post(f"/backup/rounds/{rid}/abandon").status_code, 409)


class RestartTests(BackupTestBase):
    def test_unconfirmed_round_abandoned_on_restart(self):
        for no, fill in ((1, 0xA1), (2, 0xB2), (3, 0xC3)):
            self.write(no, blk(fill))
        rid = self.open_round()
        self.fetch(rid, [1])
        self.write(2, blk(0xDD))  # 制造留存内容
        self.db.close()

        # 模拟进程重启：用同一个数据库文件新建 BackupDB
        db2 = BackupDB(path=self.db_path, total=self.TOTAL)
        abandoned = db2.conn.execute(
            "SELECT state FROM backup_rounds WHERE id=?", (rid,)
        ).fetchone()["state"]
        self.assertEqual(abandoned, ABANDONED)
        # 盘面无损、脏集仍在
        self.assertEqual(db2.read_block(2), blk(0xDD))
        self.assertEqual(
            db2.conn.execute("SELECT COUNT(*) c FROM dirty_blocks").fetchone()["c"], 3
        )
        # 留存内容随放弃被清理
        self.assertEqual(
            db2.conn.execute("SELECT COUNT(*) c FROM retained").fetchone()["c"], 0
        )

        app2 = create_app(db2)
        with TestClient(app2) as c2:
            # 可以立刻开新轮，并按原基准取全量增量
            rid2 = c2.post("/backup/rounds").json()["round_id"]
            nos = [b["block_no"] for b in c2.get(
                f"/backup/rounds/{rid2}/blocks", params={"limit": 100}
            ).json()["blocks"]]
            self.assertEqual(sorted(nos), [1, 2, 3])
            r = c2.post(f"/backup/rounds/{rid2}/fetch", json={"block_nos": nos})
            got = {i["block_no"]: base64.b64decode(i["data_base64"]) for i in r.json()["blocks"]}
            self.assertEqual(got[2], blk(0xDD))  # 取当前盘面（放弃轮的留存已释放）
            self.assertEqual(c2.post(f"/backup/rounds/{rid2}/confirm").status_code, 200)
        db2.close()

    def test_confirmed_round_survives_restart(self):
        self.write(7, blk(7))
        rid = self.open_round()
        self.fetch(rid, [7])
        self.client.post(f"/backup/rounds/{rid}/confirm")
        self.write(8, blk(8))  # 确认之后、重启之前的写入必须保留为下轮脏集
        self.db.close()

        db2 = BackupDB(path=self.db_path, total=self.TOTAL)
        self.assertEqual(
            db2.conn.execute(
                "SELECT state FROM backup_rounds WHERE id=?", (rid,)
            ).fetchone()["state"],
            CONFIRMED,
        )
        self.assertEqual(
            db2.conn.execute("SELECT block_no FROM dirty_blocks").fetchall()
            and [r["block_no"] for r in db2.conn.execute(
                "SELECT block_no FROM dirty_blocks").fetchall()],
            [8],
        )
        db2.close()


class PaginationTests(BackupTestBase):
    def test_pagination_and_limit(self):
        for no in range(0, 12):
            self.write(no, blk(no + 1))
        rid = self.open_round()
        pages: list[int] = []
        offset = 0
        while True:
            body = self.client.get(
                f"/backup/rounds/{rid}/blocks", params={"offset": offset, "limit": 5}
            ).json()
            pages.extend(b["block_no"] for b in body["blocks"])
            if offset + 5 >= body["total"]:
                break
            offset += 5
        self.assertEqual(pages, list(range(12)))
        # 每块只列一次
        self.assertEqual(len(pages), len(set(pages)))
        bad = self.client.get(f"/backup/rounds/{rid}/blocks", params={"limit": 0})
        self.assertEqual(bad.status_code, 400)
        bad = self.client.get(f"/backup/rounds/{rid}/blocks", params={"offset": -1})
        self.assertEqual(bad.status_code, 400)


if __name__ == "__main__":
    unittest.main(verbosity=2)
