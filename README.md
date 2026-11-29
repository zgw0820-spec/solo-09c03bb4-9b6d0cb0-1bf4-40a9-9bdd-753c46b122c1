# 单盘增量备份 API（FastAPI + SQLite）

定长虚拟磁盘（初始全零，按 **4 KiB 定长块**写入）的单轮增量备份服务。备份进行中
虚拟机照常写盘，服务端通过 **COW（写时复制）** 为每块最多额外保留一份备份用旧内容，
保证备份端拿到的始终是**本轮开始时的盘面**。

## 1. 设计要点

### 盘面与进度都在 SQLite

| 表 | 作用 |
| --- | --- |
| `meta` | 块大小（固定 4096）与磁盘总块数，定长盘 |
| `disk_blocks` | 当前盘面；**只存非零块**，行缺失即代表 4 KiB 全零块（初始盘面零行） |
| `dirty_blocks` | 自上次成功备份基准以来写过的块号（每块一行，天然去重） |
| `backup_rounds` | 备份轮次状态机：`open → confirmed / abandoned` |
| `round_blocks` | 本轮包含的块号（开轮时的脏集快照，每块只出现一次） |
| `round_writes` | 开轮期间被写过的块号；确认后据此重建下轮脏集 |
| `retained` | COW 留存的开轮时刻旧内容；**每块最多一行** |
| `fetched` | 备份端已取走的块号；确认的前置条件 |

### 关键语义如何满足

- **首次从初始盘面算起**：初始 `disk_blocks` / `dirty_blocks` 均为空，第一轮
  `block_count = 0`；备份端把增量补到全零镜像即得到初始盘面。
- **开备不复制数据块**：开轮只执行一次 `INSERT ... SELECT 块号` 快照，`retained`
  表保持为空（有测试断言）。
- **取块期间照常写盘 + 每块最多一份旧内容**：open 轮次中，对轮内块的**第一次**
  写入先把旧内容写入 `retained`（`INSERT OR IGNORE` 语义 + 存在性检查），之后
  反复覆盖不再产生第二份；取块优先返回留存内容，因此还原的是开轮时刻盘面。
- **每块只列一次**：`round_blocks` 主键为 `(round_id, block_no)`，列表按块号升序分页。
- **确认才推进基准，开轮后的写入留给下轮**：确认时清空旧脏集，用 `round_writes`
  重建。开轮后新写的块不在 `round_blocks` 中，本轮取不到，确认后进入下轮脏集。
- **放弃后仍按原基准取数**：abandon 不推进基准，并把开轮期间写过的块
  （`round_writes`，含不在本轮快照里的轮外新块）合并回 `dirty_blocks`，重开轮次
  重新快照同一基准下的完整脏集，不会漏备。
- **重启时未确认轮次按放弃处理**：`BackupDB` 初始化时把所有 `open` 轮次置为
  `abandoned` 并释放留存数据；已放弃轮次的 confirm/fetch/list 一律 409。
- **一次只开一轮**：存在 open 轮次时再开返回 409。

### 并发与部署约束

进程内一把可重入锁 + 单 SQLite 连接，所有操作在 `BEGIN IMMEDIATE` 事务内完成，
WAL 模式、`synchronous=FULL`。因此 **Compose 固定单 uvicorn worker**；多副本部署
需要换成带外部锁/独立写者的架构，不在本次范围内。

## 2. 启动方式

### Docker Compose（推荐）

```bash
docker compose up --build
# 服务监听 http://localhost:8000 ，数据落在命名卷 backup-data 的 /data/backup.db
```

环境变量（`docker-compose.yml` 可调）：

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `DISK_TOTAL_BLOCKS` | `65536` | 磁盘总块数（默认 256 MiB 盘），建库后不可改 |
| `BACKUP_DB_PATH` | `/data/backup.db` | SQLite 文件路径 |
| `BACKUP_MAX_PAGE_LIMIT` | `1024` | 块号列表单页最大条数 |

### 本地裸跑（无需 Docker）

```bash
pip install -r requirements.txt
uvicorn app.main:app --host 127.0.0.1 --port 8000 --workers 1
# Swagger 文档: http://127.0.0.1:8000/docs
```

## 3. API 一览与演示请求

写盘接口请求体是**原始 4096 字节**；取块接口返回 JSON，块内容用 base64 编码。

```bash
BASE=http://127.0.0.1:8000

# 盘面信息（总块数、非零块、脏集计数、当前 open 轮次进度）
curl -sS "$BASE/disk/info" | jq .

# 写一个 4 KiB 块（块号 10，内容 0xA1 填满）
python3 -c "import sys;sys.stdout.buffer.write(bytes([0xA1])*4096)" \
  | curl -sS -X PUT --data-binary @- "$BASE/disk/blocks/10" | jq .

# 读当前盘面的某个块（返回原始字节，调试用）
curl -sS "$BASE/disk/blocks/10" -o block10.bin

# 1) 开一轮备份（只快照块号，不复制数据）
ROUND=$(curl -sS -X POST "$BASE/backup/rounds" | jq .round_id)

# 2) 分页列出本轮块号（每块只列一次，按块号升序）
curl -sS "$BASE/backup/rounds/$ROUND/blocks?offset=0&limit=256" | jq .

# 3) 分次取块（可多次调用，重复取同一块幂等）
curl -sS -X POST -H 'Content-Type: application/json' \
  -d '{"block_nos":[10]}' "$BASE/backup/rounds/$ROUND/fetch" | jq .

# 4) 全部取完后确认，推进基准；未取完会 409
curl -sS -X POST "$BASE/backup/rounds/$ROUND/confirm" | jq .

# 放弃本轮（基准不动，脏集保留；已放弃轮次不能再确认）
curl -sS -X POST "$BASE/backup/rounds/$ROUND/abandon" | jq .

# 查询轮次状态
curl -sS "$BASE/backup/rounds/$ROUND" | jq .
```

完整可执行演示：

```bash
scripts/demo.sh           # 写盘→开备→期间写盘→COW 还原校验→确认→第二轮增量
scripts/demo_abandon.sh   # 单轮互斥、放弃、409 反例、重开按原基准取数
```

### 备份端还原流程

1. `POST /backup/rounds` 开轮，得到 `round_id` 与块数；
2. 分页 `GET .../blocks` 拿全块号，分批 `POST .../fetch` 取内容，**按块号补到上一份
   镜像**（未列出的块沿用上份镜像内容；首轮上份镜像为全零盘）；
3. 校验无遗漏后 `POST .../confirm`；若失败/放弃，镜像保持不变，稍后重开一轮即可。

## 4. 自测

```bash
python3 -m unittest tests.test_e2e -v
```

20 个用例覆盖：初始全零/首轮语义、脏集去重、零块删行、参数校验、单轮互斥、
开轮零数据复制、COW 旧内容唯一、多线程并发写盘+取块的还原一致性、分次取块、
确认前置条件与基准推进、两轮镜像链式还原、放弃语义（含放弃时把轮内写入合并回
脏集，防止轮外新块漏备）、重启恢复、分页。

## 5. 目录结构

```
app/            FastAPI 应用（config.py / db.py 存储层 / main.py 路由）
tests/          端到端自测（httpx/Starlette TestClient，无需起服务）
scripts/        curl 演示脚本
Dockerfile, docker-compose.yml, requirements.txt
```

## 6. 已知限制 / 未完成项

- 环境内没有 Docker 守护进程，Compose 文件仅做了 YAML 与构建逻辑静态核对，
  未实际 `docker compose up` 跑过；服务本身已用本地 uvicorn 完整自测。
- 单 worker 部署是有意约束（进程内锁），不支持水平扩容多副本。
- 写盘单位固定为整块 4 KiB，未实现子块/字节级写或大块聚合写。
- 未做鉴权/TLS，假定运行在可信内网；生产暴露前需自行加网关认证。
