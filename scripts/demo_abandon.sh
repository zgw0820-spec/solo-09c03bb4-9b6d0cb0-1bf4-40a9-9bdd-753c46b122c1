#!/usr/bin/env bash
# 放弃/重启恢复语义演示：放弃后基准不动；已放弃轮次不能再确认；重复开轮被拒。
set -euo pipefail
BASE="${BASE:-http://127.0.0.1:8000}"
BS=4096

mkblock() { python3 -c "import sys;sys.stdout.buffer.write(bytes([$1])*$BS)"; }

echo "== 写两个块 =="
mkblock 70 | curl -fsS -X PUT --data-binary @- "$BASE/disk/blocks/5"  | jq .
mkblock 71 | curl -fsS -X PUT --data-binary @- "$BASE/disk/blocks/6"  | jq .

echo "== 开第一轮，取走块 5 但不确认 =="
R1=$(curl -fsS -X POST "$BASE/backup/rounds" | jq .round_id)
curl -fsS -X POST -H 'Content-Type: application/json' \
  -d '{"block_nos":[5]}' "$BASE/backup/rounds/$R1/fetch" | jq '.blocks | length'

echo "== 一次只开一轮：再开应 409 =="
curl -sS -o /tmp/conflict.json -w "HTTP %{http_code}\n" -X POST "$BASE/backup/rounds"
cat /tmp/conflict.json | jq .

echo "== 放弃第一轮（基准不推进，脏集保留）=="
curl -fsS -X POST "$BASE/backup/rounds/$R1/abandon" | jq .

echo "== 已放弃轮次不能再确认/取块：应 409 =="
curl -sS -o /tmp/dead.json -w "confirm HTTP %{http_code}\n" \
  -X POST "$BASE/backup/rounds/$R1/confirm"; cat /tmp/dead.json | jq .
curl -sS -o /tmp/dead2.json -w "fetch   HTTP %{http_code}\n" \
  -X POST -H 'Content-Type: application/json' -d '{"block_nos":[5]}' \
  "$BASE/backup/rounds/$R1/fetch"; cat /tmp/dead2.json | jq .

echo "== 重新开轮：仍按原基准取数，块 5、6 都还在 =="
R2=$(curl -fsS -X POST "$BASE/backup/rounds" | jq .round_id)
curl -fsS "$BASE/backup/rounds/$R2/blocks?limit=100" | jq '.blocks[].block_no'

echo "== 未取完直接确认：应 409 =="
curl -sS -o /tmp/incomplete.json -w "HTTP %{http_code}\n" \
  -X POST "$BASE/backup/rounds/$R2/confirm"; cat /tmp/incomplete.json | jq .

echo "== 全部取走后确认成功 =="
curl -fsS -X POST -H 'Content-Type: application/json' \
  -d '{"block_nos":[5,6]}' "$BASE/backup/rounds/$R2/fetch" >/dev/null
curl -fsS -X POST "$BASE/backup/rounds/$R2/confirm" | jq .
