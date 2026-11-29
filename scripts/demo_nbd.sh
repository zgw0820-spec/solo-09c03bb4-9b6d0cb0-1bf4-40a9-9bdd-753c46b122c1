#!/usr/bin/env bash
# NBD + HTTP 联合演示：
#   qemu-io 直接读写 NBD 盘 -> HTTP API 读到同一盘面 -> 开备 -> 备份期间 NBD 继续写
#   -> 取块拿到开轮时刻内容 -> 确认后增量进入下一轮。
#
# 依赖: curl、jq、python3、qemu-io（qemu-utils）。
# 用法:
#   docker compose up -d --build
#   BASE=http://127.0.0.1:8000 NBD=nbd://127.0.0.1:10809/disk scripts/demo_nbd.sh
set -euo pipefail

BASE="${BASE:-http://127.0.0.1:8000}"
NBD="${NBD:-nbd://127.0.0.1:10809/disk}"
BS=4096
WORK="${WORK:-/tmp/nbd-demo}"
mkdir -p "$WORK"

if ! command -v qemu-io >/dev/null 2>&1; then
  echo "找不到 qemu-io，请先安装 qemu-utils（Debian/Ubuntu: apt-get install qemu-utils）" >&2
  exit 1
fi
command -v jq >/dev/null || { echo "需要 jq" >&2; exit 1; }

qio() { qemu-io -f raw "$NBD" "$@"; }

echo "== 0. 健康检查 / NBD 参数 =="
curl -fsS "$BASE/health" | jq .
curl -fsS "$BASE/nbd/info" | jq .

echo "== 1. qemu-io 写 4 KiB @ 0（0xAB），FLUSH 后读回校验 =="
qio -c 'write -P 0xAB 0 4096' -c 'flush' -c 'read -P 0xAB 0 4096'

echo "== 2. qemu-io 按扇区写：0x11 @ 4096、0x22 @ 4608（同一 4 KiB 块的两个扇区）=="
qio -c 'write -P 0x11 4096 512' -c 'write -P 0x22 4608 512' -c 'flush' \
    -c 'read -P 0x11 4096 512' -c 'read -P 0x22 4608 512'

echo "== 3. 跨块一次写：4096 字节 @ 2048（块0 后半 + 块1 前半）=="
qio -c 'write -P 0x33 2048 4096' -c 'flush' -c 'read -P 0x33 2048 4096'

echo "== 4. HTTP API 读同一盘面（块0 偏移 2048 应为 0x33）=="
curl -fsS "$BASE/disk/blocks/0" -o "$WORK/block0.bin"
python3 - "$WORK/block0.bin" <<'PY'
import sys
data = open(sys.argv[1], "rb").read()
assert len(data) == 4096
assert data[2048:] == b"\x33" * 2048, "NBD 写入未反映到 HTTP 盘面"
print("校验通过: HTTP 读到 NBD 写入的 0x33")
PY

echo "== 5. HTTP API 写块 40（0xC3），qemu-io 读回校验 =="
python3 -c "import sys;sys.stdout.buffer.write(bytes([0xC3])*4096)" \
  | curl -fsS -X PUT --data-binary @- "$BASE/disk/blocks/40" | jq .
qio -c 'read -P 0xC3 163840 4096'

echo "== 6. 开轮前抓取基线盘面（备份端视角：逐块 HTTP 读），再开一轮备份 =="
ROUND=$(curl -fsS -X POST "$BASE/backup/rounds" | tee "$WORK/open.json" | jq .round_id)
jq . "$WORK/open.json"
curl -fsS "$BASE/backup/rounds/$ROUND/blocks?limit=100" | jq .
# 记录本轮所有块在开轮时刻的内容（开轮后立即取，此时尚无新写入）。
ALL_NOS=$(curl -fsS "$BASE/backup/rounds/$ROUND/blocks?limit=100" | jq -c '[.blocks[].block_no]')
: > "$WORK/baseline.bin"
for no in $(echo "$ALL_NOS" | jq -r '.[]'); do
  curl -fsS "$BASE/disk/blocks/$no" >> "$WORK/baseline.bin"
done

echo "== 7. 备份进行中：qemu-io 覆盖块0（0xDD），并写轮外新块 50（0xE5）=="
qio -c 'write -P 0xDD 0 4096' -c 'flush' \
    -c 'write -P 0xE5 204800 4096' -c 'flush' \
    -c 'read -P 0xDD 0 4096'

echo "== 8. 取块：内容必须等于开轮时刻基线（块0 为 0xDD 之前的旧值）=="
curl -fsS -X POST -H 'Content-Type: application/json' \
  -d "{\"block_nos\":$ALL_NOS}" "$BASE/backup/rounds/$ROUND/fetch" > "$WORK/fetch.json"
jq '.blocks | map(.block_no)' "$WORK/fetch.json"
python3 - "$WORK/fetch.json" "$WORK/baseline.bin" "$ALL_NOS" <<'PY'
import base64, json, sys
rows = json.load(open(sys.argv[1]))["blocks"]
data = {r["block_no"]: base64.b64decode(r["data_base64"]) for r in rows}
nos = json.loads(sys.argv[3])
baseline = open(sys.argv[2], "rb").read()
assert sorted(data) == sorted(nos), (sorted(data), sorted(nos))
for i, no in enumerate(nos):
    assert data[no] == baseline[i * 4096:(i + 1) * 4096], f"块 {no} 与开轮时刻内容不一致"
assert data[0] != b"\xDD" * 4096
assert 50 not in data, "开轮后的新块不应出现在本轮"
print("校验通过: 取块内容逐字节等于开轮时刻盘面")
PY

echo "== 9. 确认本轮，再开一轮：增量应包含块0（新值 0xDD）与块50（0xE5）=="
curl -fsS -X POST "$BASE/backup/rounds/$ROUND/confirm" | jq .
R2=$(curl -fsS -X POST "$BASE/backup/rounds" | jq .round_id)
NOS=$(curl -fsS "$BASE/backup/rounds/$R2/blocks?limit=100" | jq -c '[.blocks[].block_no]')
echo "第二轮块号: $NOS"
curl -fsS -X POST -H 'Content-Type: application/json' \
  -d "{\"block_nos\":$NOS}" "$BASE/backup/rounds/$R2/fetch" > "$WORK/fetch2.json"
python3 - "$WORK/fetch2.json" <<'PY'
import base64, json, sys
rows = json.load(open(sys.argv[1]))["blocks"]
data = {r["block_no"]: base64.b64decode(r["data_base64"]) for r in rows}
assert data[0] == b"\xDD" * 4096
assert data[50] == b"\xE5" * 4096
print("校验通过: 下一轮增量包含备份期间的 NBD 写入")
PY
curl -fsS -X POST "$BASE/backup/rounds/$R2/confirm" | jq .
echo "演示完成：qemu-io 读写与 HTTP 开备/取块走的是同一份盘面。"
