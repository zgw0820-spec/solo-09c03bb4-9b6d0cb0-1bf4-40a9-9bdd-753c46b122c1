# 单盘增量备份服务（FastAPI + SQLite + NBD）

定长虚拟磁盘（初始全零，按 **4 KiB 定长块**写入）的单轮增量备份服务。既提供
HTTP API，也把**同一份盘面**以**标准 NBD** 协议导出，虚拟机可直接当作网络块设备
读写。备份进行中虚拟机照常写盘，服务端通过 **COW（写时复制）** 为每块最多额外
保留一份备份用旧内容，保证备份端拿到的始终是**本轮开始时的盘面**。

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
WAL 模式、`synchronous=FULL`。**HTTP API 与 NBD 导出跑在同一个进程、共享同一个
`BackupDB` 实例与同一把锁**，所以两条路径天然看到同一份盘面。因此 **Compose 固定
单 uvicorn worker**；多副本部署需要换成带外部锁/独立写者的架构，不在本次范围内。

### NBD 导出

`app/nbd.py` 实现 fixed newstyle 握手（`EXPORT_NAME` / `LIST` / `INFO` / `GO`），
导出名 `disk`，传输阶段支持：

| 命令 | 语义 |
| --- | --- |
| `NBD_CMD_READ` | 区间读，偏移/长度按 **512 字节**对齐，单次 ≤ **1 MiB** |
| `NBD_CMD_WRITE` | 区间写，同上对齐与上限；`FUA` 标志会顺带刷盘 |
| `NBD_CMD_FLUSH` | WAL checkpoint，保证已提交写入落稳 |
| 其它（TRIM 等） | 未广告，回复 `ENOTSUP(95)` |

关键约束的落实方式：

- **与 HTTP 共用盘面**：NBD handler 直接调用 `BackupDB.read_range/write_range`，
  与 HTTP 路由操作同一张表、同一把锁。
- **对齐与上限**：`_check_range` 统一校验 512 对齐、单次 ≤ 1 MiB、不越盘尾，违规
  返回 `EINVAL(22)`，连接保持可用。
- **跨块写一次生效**：`write_range` 把整段写入放在**一个事务**里，逐块做字节级
  “读-改-写”，要么全部提交、要么全部回滚。
- **同块不同扇区并发写都保留**：每个请求的读-改-写都在同一把锁 + `BEGIN IMMEDIATE`
  内完成，两个请求串行叠加各自扇区，不会互相覆盖。
- **写数据没收齐即断线不改盘面**：只有 `recv_exact` 收满整段 payload 后才调用存储层；
  断线直接丢弃本请求，`disk_blocks`、`dirty_blocks`、`round_writes`、`retained` 均不受影响。
- **收数据期间 HTTP 照常**：收 payload 时不持锁，HTTP 写盘/开备可并行进行。
- **备份语义不变**：NBD 写走同一 `_write_block_locked`，开轮后首次写仍做 COW 留存，
  已有轮次取块仍返回开轮时刻内容，确认后按原规则计入下一轮增量。
- **重启后可读**：每次写事务 `synchronous=FULL` 提交，进程重启后从 SQLite 读回。

NBD 参数：扇区 512 B、推荐块 4 KiB、单次上限 1 MiB（通过 `NBD_INFO_BLOCK_SIZE`
告知客户端）。`GET /nbd/info` 返回实际监听地址等参数。

## 2. 启动方式

### Docker Compose（推荐）

```bash
docker compose up --build
# HTTP API:  http://localhost:8000
# NBD 导出:  nbd://localhost:10809/disk
# 数据落在命名卷 backup-data 的 /data/backup.db
```

环境变量（`docker-compose.yml` 可调）：

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `DISK_TOTAL_BLOCKS` | `65536` | 磁盘总块数（默认 256 MiB 盘），建库后不可改 |
| `BACKUP_DB_PATH` | `/data/backup.db` | SQLite 文件路径 |
| `BACKUP_MAX_PAGE_LIMIT` | `1024` | 块号列表单页最大条数 |
| `NBD_ENABLED` | `1` | 是否启动 NBD 导出 |
| `NBD_HOST` | `0.0.0.0` | NBD 监听地址 |
| `NBD_PORT` | `10809` | NBD 监听端口 |

### 本地裸跑（无需 Docker）

```bash
pip install -r requirements.txt
pip install qemu-utils              # 只是想用 qemu-io 演示时才需要
uvicorn app.main:app --host 127.0.0.1 --port 8000 --workers 1
# Swagger 文档: http://127.0.0.1:8000/docs
# NBD: nbd://127.0.0.1:10809/disk （NBD_ENABLED=0 可关闭）
```

## 3. API 一览与演示请求

写盘接口请求体是**原始 4096 字节**；取块接口返回 JSON，块内容用 base64 编码。

### 3.1 NBD 读写的 qemu-io 演示

```bash
NBD=nbd://127.0.0.1:10809/disk

# 写 4 KiB @ 0、刷盘、读回校验
qemu-io -f raw "$NBD" -c 'write -P 0xAB 0 4096' -c 'flush' -c 'read -P 0xAB 0 4096'

# 同一 4 KiB 块内两个 512 字节扇区分别写（都保留）
qemu-io -f raw "$NBD" -c 'write -P 0x11 4096 512' -c 'write -P 0x22 4608 512' \
  -c 'flush' -c 'read -P 0x11 4096 512' -c 'read -P 0x22 4608 512'

# 一次跨 4 KiB 块的写（块0 后半 + 块1 前半，整体生效）
qemu-io -f raw "$NBD" -c 'write -P 0x33 2048 4096' -c 'flush' -c 'read -P 0x33 2048 4096'
```

完整联合演示：`scripts/demo_nbd.sh` —— qemu-io 读写 NBD → HTTP 读同一盘面 →
HTTP 开备 → 备份期间 qemu-io 继续写 → 取块逐字节校验等于开轮时刻盘面 →
确认后增量进入下一轮。

### 3.2 HTTP API 演示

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
scripts/demo_nbd.sh       # qemu-io 读写 NBD ↔ HTTP 共用盘面 + 开备/取块联合演示
```

### 备份端还原流程

1. `POST /backup/rounds` 开轮，得到 `round_id` 与块数；
2. 分页 `GET .../blocks` 拿全块号，分批 `POST .../fetch` 取内容，**按块号补到上一份
   镜像**（未列出的块沿用上份镜像内容；首轮上份镜像为全零盘）；
3. 校验无遗漏后 `POST .../confirm`；若失败/放弃，镜像保持不变，稍后重开一轮即可。

> 也可以用 NBD 直接挂载磁盘读写，但备份仍需走 HTTP 的 `/backup/*` 接口（NBD 只
> 提供盘面数据通路，不承载备份轮次控制）。

## 4. 自测

```bash
python3 -m unittest tests.test_e2e tests.test_nbd -v
# 仅 NBD：python3 -m unittest tests.test_nbd -v
```

- `tests/test_e2e.py`（20 个用例）：初始全零/首轮语义、脏集去重、零块删行、参数校验、
  单轮互斥、开轮零数据复制、COW 旧内容唯一、多线程并发写盘+取块的还原一致性、
  分次取块、确认前置条件与基准推进、两轮镜像链式还原、放弃/重启语义、分页。
- `tests/test_nbd.py`（22 个用例）：真实 TCP + 裸协议客户端覆盖握手（LIST/INFO/GO/
  EXPORT_NAME）、对齐与 1 MiB 上限、越界/未支持命令错误码、读写往返、跨块写一次
  生效、同块不同扇区并发写都保留、写数据未收齐即断线不改盘面/备份进度、收数据期间
  HTTP 写盘与开备不被阻塞、开备期间 NBD 写的 COW 与下轮增量、FLUSH、重启持久化、
  HTTP 与 NBD 共用盘面。

## 5. 目录结构

```
app/            FastAPI 应用（config.py 配置 / db.py 存储层 / main.py 路由 / nbd.py NBD 导出）
tests/          端到端自测（e2e 用 TestClient；nbd 用真实 TCP + 裸协议客户端）
scripts/        curl / qemu-io 演示脚本
Dockerfile, docker-compose.yml, requirements.txt
```

## 6. 已知限制 / 未完成项

- **未在 Docker 中实测**：本环境没有 Docker 守护进程，Compose 文件仅做了 YAML 与
  构建逻辑静态核对；服务本身已用本地 uvicorn 完整跑过，qemu-io 也已对真实 NBD
  端口完成读写/FLUSH 演示与错误码验证。
- **未实现结构化回复（structured reply）**：客户端请求该选项时回复 `UNSUP`，
  qemu/内核 NBD 会退回简单回复，功能不受影响。`NBD_CMD_WRITE_ZEROES` / `TRIM` /
  `CACHE` 未实现，回复 `ENOTSUP`。
- **NBD 为明文 TCP**：未做 TLS/认证；假定运行在可信内网，生产暴露前需自行加隔离。
- 单 worker 部署是有意约束（进程内锁），不支持水平扩容多副本。
- NBD 端口与 HTTP 同进程；`NBD_ENABLED=0` 可只保留 HTTP API。
- 写盘存储单位仍为 4 KiB 块；子块写入在存储层做“读-改-写”合并，未做更细粒度的
  页级存储优化。
