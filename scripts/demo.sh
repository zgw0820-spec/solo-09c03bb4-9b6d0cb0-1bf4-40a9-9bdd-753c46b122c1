#!/usr/bin/env bash
# API 演示：写盘 -> 开备 -> 取块期间继续写盘 -> 还原创面校验 -> 确认推进基准。
# 依赖: curl、jq、python3。用法: BASE=http://127.0.0.1:8000 scripts/demo.sh
set -euo pipefail

BASE="${BASE:-http://127.0.0.1:8000}"
BS=4096

mkblock() {  # $1 = 填充字节值，输出恰好 4096 字节
  python3 -c "import sys;sys.stdout.buffer.write(bytes([$1])*$BS)"
}

echo "== 0. 健康检查 / 盘面信息 =="
curl -fsS "$BASE/health" | jq .
curl -fsS "$BASE/disk/info" | jq .

echo "== 1. 写盘: 块 10=0xA1, 块 20=0xB2, 块 30=0xC3 =="
mkblock 161 > /tmp/blk_a1.bin   # 0xA1
mkblock 178 > /tmp/blk_b2.bin   # 0xB2
mkblock 195 > /tmp/blk_c3.bin   # 0xC3
curl -fsS -X PUT --data-binary @/tmp/blk_a1.bin "$BASE/disk/blocks/10" | jq .
curl -fsS -X PUT --data-binary @/tmp/blk_b2.bin "$BASE/disk/blocks/20" | jq .
curl -fsS -X PUT --data-binary @/tmp/blk_c3.bin "$BASE/disk/blocks/30" | jq .

echo "== 2. 开一轮备份（不复制数据块，只快照脏块号）=="
ROUND=$(curl -fsS -X POST "$BASE/backup/rounds" | tee /tmp/open.json | jq .round_id)
jq . /tmp/open.json

echo "== 3. 取块期间照常写盘: 块 20 被覆盖为 0xDD =="
mkblock 221 > /tmp/blk_dd.bin
curl -fsS -X PUT --data-binary @/tmp/blk_dd.bin "$BASE/disk/blocks/20" | jq .
# 块 40 是开轮后新写的，不应出现在本轮，应留给下轮
curl -fsS -X PUT --data-binary @/tmp/blk_dd.bin "$BASE/disk/blocks/40" | jq .

echo "== 4. 分页列出本轮块号（每块只出现一次）=="
curl -fsS "$BASE/backup/rounds/$ROUND/blocks?offset=0&limit=100" | jq .

echo "== 5. 分次取块: 先取 10/20，再取 30 =="
curl -fsS -X POST -H 'Content-Type: application/json' \
  -d '{"block_nos":[10,20]}' "$BASE/backup/rounds/$ROUND/fetch" > /tmp/fetch1.json
curl -fsS -X POST -H 'Content-Type: application/json' \
  -d '{"block_nos":[30]}' "$BASE/backup/rounds/$ROUND/fetch" > /tmp/fetch2.json
jq . /tmp/fetch1.json

echo "== 6. 把取到的块补到上一份镜像（初始全零），并校验还原创面 =="
python3 - "$ROUND" <<'PY'
import base64, json, sys
round_id = int(sys.argv[1])
image = {}  # 上一份镜像为初始全零盘，零块无需落盘
for path in ("/tmp/fetch1.json", "/tmp/fetch2.json"):
    payload = json.load(open(path))
    assert payload["round_id"] == round_id
    for item in payload["blocks"]:
        image[item["block_no"]] = base64.b64decode(item["data_base64"])
# 期望还原的是“本轮开始时”的盘面: 10=A1, 20=B2(旧内容!), 30=C3
assert image[10] == bytes([0xA1]) * 4096
assert image[20] == bytes([0xB2]) * 4096, "COW 旧内容错误"
assert image[30] == bytes([0xC3]) * 4096
assert 40 not in image, "开轮后的新写块不应出现在本轮"
print("还原校验通过: 镜像等于本轮开始时的盘面")
PY

echo "== 7. 查看轮次进度（已取 3/3；未取完禁止确认的反例见 demo_abandon.sh）=="
curl -fsS "$BASE/backup/rounds/$ROUND" | jq .

echo "== 8. 确认本轮，推进基准；开轮后的写入（块40、块20新值）留给下轮 =="
curl -fsS -X POST "$BASE/backup/rounds/$ROUND/confirm" | jq .
curl -fsS "$BASE/disk/info" | jq .

echo "== 9. 再开一轮，应只看到基准之后的增量块（块20新值、块40）=="
R2=$(curl -fsS -X POST "$BASE/backup/rounds" | tee /tmp/open2.json | jq .round_id)
jq . /tmp/open2.json
NOS=$(curl -fsS "$BASE/backup/rounds/$R2/blocks?limit=100" | jq '[.blocks[].block_no]')
curl -fsS -X POST -H 'Content-Type: application/json' \
  -d "{\"block_nos\":$NOS}" "$BASE/backup/rounds/$R2/fetch" > /tmp/fetch3.json
echo "第二轮取到的块号（应只有 20 和 40）:"
jq '.blocks | map(.block_no)' /tmp/fetch3.json
# 校验第二轮块20取到的是开轮后的新值 0xDD
python3 - <<'PY'
import base64, json
rows = json.load(open("/tmp/fetch3.json"))["blocks"]
b20 = next(b for b in rows if b["block_no"] == 20)
assert base64.b64decode(b20["data_base64"]) == bytes([0xDD]) * 4096
print("块20第二轮内容为新值 0xDD，符合预期")
PY
curl -fsS -X POST "$BASE/backup/rounds/$R2/confirm" | jq .
echo "演示完成：两轮备份均已确认，基准已推进到最新盘面。"
