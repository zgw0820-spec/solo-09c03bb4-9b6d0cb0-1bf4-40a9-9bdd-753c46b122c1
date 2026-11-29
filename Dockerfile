FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    BACKUP_DB_PATH=/data/backup.db \
    NBD_ENABLED=1 \
    NBD_PORT=10809

WORKDIR /app

COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app

# 两个端口：
#   8000  HTTP API（写块 / 开备 / 取块）
#   10809 标准 NBD 导出（与 HTTP 共用同一盘面）
EXPOSE 8000 10809

# 单 worker：进程内用一把锁串行化 SQLite 事务，NBD 服务线程与 HTTP 共享同一连接，
# 保证 COW/轮次状态机一致性。
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000", "--workers", "1"]
