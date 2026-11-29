"""FastAPI 入口：单盘 4 KiB 块写盘 + 单轮增量备份 API + NBD 导出。"""

from __future__ import annotations

import base64
from contextlib import asynccontextmanager
from typing import Optional

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response
from pydantic import BaseModel, Field

from . import config
from .db import ABANDONED, CONFIRMED, OPEN, BackupDB, BackupError
from .nbd import NBDExportServer


class FetchRequest(BaseModel):
    block_nos: list[int] = Field(..., min_length=1, description="本轮要取的块号列表")


class BlockNosResponse(BaseModel):
    round_id: int
    total: int
    offset: int
    limit: int
    blocks: list[dict]


def create_app(db: Optional[BackupDB] = None, *, start_nbd: bool = False) -> FastAPI:
    db_obj: BackupDB = db or BackupDB()
    nbd_state: dict[str, Optional[NBDExportServer]] = {"server": None}

    @asynccontextmanager
    async def lifespan(_: FastAPI):
        if start_nbd and config.nbd_enabled():
            server = NBDExportServer(db_obj, config.nbd_host(), config.nbd_port()).start()
            nbd_state["server"] = server
        try:
            yield
        finally:
            server = nbd_state["server"]
            if server is not None:
                server.stop()
                nbd_state["server"] = None

    app = FastAPI(
        title="单盘增量备份 API",
        version="1.1.0",
        description=(
            "定长磁盘（初始全零，4 KiB 块）+ 单轮增量备份 + 标准 NBD 导出。"
            "备份期间照常写盘，服务端按 COW 每块最多留存一份旧内容。"
        ),
        lifespan=lifespan,
    )
    app.state.db = db_obj

    @app.exception_handler(BackupError)
    async def _backup_error_handler(_: Request, exc: BackupError) -> JSONResponse:
        return JSONResponse(status_code=exc.status_code, content={"detail": exc.detail})

    # ------------------------------------------------------------- 盘面相关
    @app.get("/health")
    def health() -> dict:
        return {"status": "ok"}

    @app.get("/disk/info")
    def disk_info() -> dict:
        return db_obj.status()

    @app.get("/nbd/info")
    def nbd_info() -> dict:
        """NBD 导出参数：监听地址、导出名、扇区粒度、单次上限、支持的命令。"""
        server = nbd_state["server"]
        if server is not None:
            return server.info()
        base = {
            "enabled": config.nbd_enabled(),
            "export_name": "disk",
            "size_bytes": db_obj.meta()["total_blocks"] * config.BLOCK_SIZE,
            "sector_size": config.SECTOR_SIZE,
            "max_transfer_bytes": config.MAX_TRANSFER,
            "commands": ["READ", "WRITE", "FLUSH"],
        }
        if base["enabled"]:
            base["listen_host"] = config.nbd_host()
            base["listen_port"] = config.nbd_port()
        return base

    @app.put("/disk/blocks/{block_no}")
    async def write_block(block_no: int, request: Request) -> dict:
        """写一个 4 KiB 块（请求体即原始 4096 字节）。"""
        data = await request.body()
        return db_obj.write_block(block_no, data)

    @app.get("/disk/blocks/{block_no}")
    def read_block(block_no: int) -> Response:
        """读当前盘面的一个块（调试/校验用），返回原始 4096 字节。"""
        return Response(content=db_obj.read_block(block_no), media_type="application/octet-stream")

    # ------------------------------------------------------------- 备份轮次
    @app.post("/backup/rounds", status_code=201)
    def open_round() -> dict:
        """开一轮备份。只快照脏块号，不复制任何数据块。"""
        return db_obj.open_round()

    @app.get("/backup/rounds/{round_id}")
    def get_round(round_id: int) -> dict:
        return db_obj.round_state(round_id)

    @app.get("/backup/rounds/{round_id}/blocks", response_model=BlockNosResponse)
    def list_round_blocks(round_id: int, offset: int = 0, limit: int = 256) -> dict:
        """分页列出本轮包含的块号；每块只列一次，按块号升序。"""
        if offset < 0:
            raise BackupError(400, "offset 不能为负")
        cap = config.max_page_limit()
        if limit < 1 or limit > cap:
            raise BackupError(400, f"limit 合法范围 [1, {cap}]")
        return db_obj.list_round_blocks(round_id, offset, limit)

    @app.post("/backup/rounds/{round_id}/fetch")
    def fetch_round_blocks(round_id: int, payload: FetchRequest) -> dict:
        """取块内容（base64 编码，便于 JSON 传输）。

        备份端可分次调用；返回的是开轮时刻的块内容，与期间新写入互不干扰。
        """
        rows = db_obj.fetch_blocks(round_id, payload.block_nos)
        return {
            "round_id": round_id,
            "blocks": [
                {"block_no": row["block_no"], "data_base64": base64.b64encode(row["data"]).decode()}
                for row in rows
            ],
        }

    @app.post("/backup/rounds/{round_id}/confirm")
    def confirm_round(round_id: int) -> dict:
        """确认本轮成功，推进基准（必须先把本轮块全部取走）。"""
        return db_obj.confirm_round(round_id)

    @app.post("/backup/rounds/{round_id}/abandon")
    def abandon_round(round_id: int) -> dict:
        """放弃本轮。基准保持不变，脏集保持不变，已放弃轮次不能再确认。"""
        return db_obj.abandon_round(round_id)

    @app.get("/backup/states")
    def backup_legend() -> dict:
        return {"states": [OPEN, CONFIRMED, ABANDONED]}

    return app


app = create_app(start_nbd=True)
