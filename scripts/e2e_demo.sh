#!/usr/bin/env bash
# 手工端到端验证脚本（依赖 curl + python3 标准库）
# 建议配合：RENDEZVOUS_LEASE_TTL=8 RENDEZVOUS_REAP_INTERVAL=0.5
set -euo pipefail
BASE=${BASE:-http://127.0.0.1:8088}
J() { python3 -c '
import json, sys
try:
    d = json.load(sys.stdin)
except Exception:
    print("<< 非 JSON 响应 >>"); sys.exit(1)
try:
    print(eval(sys.argv[1], {"d": d}))
except Exception:
    print(json.dumps(d, ensure_ascii=False))
' "$1"; }

echo "== 1. worker-1 / worker-2 报到，凑齐 2 人成轮 =="
W1=$(curl -sS "$BASE/checkin" -H 'content-type: application/json' \
  -d '{"instance_id":"worker-1","address":"10.0.0.1:7000"}')
echo "$W1" | J 'd["event"] + " state=" + d["state"]'
W2=$(curl -sS "$BASE/checkin" -H 'content-type: application/json' \
  -d '{"instance_id":"worker-2","address":"10.0.0.2:7000"}')
echo "$W2" | J '"round=" + str(d["group"]["round_id"]) + " ranks=" + str(d["group"]["rank_by_instance"])'
L1=$(echo "$W1" | J 'd["lease_id"]'); L2=$(echo "$W2" | J 'd["lease_id"]')

echo "== 2. worker-1 重复报到，沿用原租约 =="
curl -sS "$BASE/checkin" -H 'content-type: application/json' \
  -d '{"instance_id":"worker-1","address":"10.0.0.1:7000"}' \
  | J '"event=" + d["event"] + " same_lease=" + str(d["lease_id"]=="'"$L1"'")'

echo "== 3. worker-3 报到：组满，只做候补 =="
W3=$(curl -sS "$BASE/checkin" -H 'content-type: application/json' \
  -d '{"instance_id":"worker-3","address":"10.0.0.3:7000"}')
L3=$(echo "$W3" | J 'd["lease_id"]')
echo "$W3" | J '"state=" + d["state"] + " group=" + str(d["group"])'

echo "== 4. worker-3 等组 1s 超时 -> 408 =="
curl -sS -o /tmp/r4.json -w 'http=%{http_code} ' "$BASE/wait" -H 'content-type: application/json' \
  -d '{"lease_id":"'"$L3"'","timeout":1}'; cat /tmp/r4.json; echo

echo "== 5. worker-3 长轮询挂起（后台），期间拆轮 =="
(curl -sS "$BASE/wait" -H 'content-type: application/json' \
  -d '{"lease_id":"'"$L3"'","timeout":20}' > /tmp/wait3.json) &
WPID=$!
sleep 1

echo "== 6. worker-2/3 在 ttl 过半前续租保活，worker-1 不续租 =="
curl -sS "$BASE/renew" -H 'content-type: application/json' -d "{\"lease_id\":\"$L2\"}" >/dev/null
curl -sS "$BASE/renew" -H 'content-type: application/json' -d "{\"lease_id\":\"$L3\"}" >/dev/null
echo "已续租 worker-2/3；等待 worker-1 租约自然过期（ttl=8s）..."
sleep 7.5
echo "-- worker-1 迟到续租 -> 410，无法恢复 --"
curl -sS -w '\nhttp=%{http_code}\n' "$BASE/renew" -H 'content-type: application/json' -d "{\"lease_id\":\"$L1\"}"

echo "== 7. worker-2 续租答复告知 must_exit（旧轮已失效） =="
curl -sS "$BASE/renew" -H 'content-type: application/json' -d "{\"lease_id\":\"$L2\"}" \
  | J '"event=" + d["event"] + " must_exit=" + str(d["must_exit"]) + " state=" + d["state"]'

echo "== 8. worker-2 未 leave 就申请分组 -> 409 =="
curl -sS -w '\nhttp=%{http_code}\n' "$BASE/wait" -H 'content-type: application/json' \
  -d "{\"lease_id\":\"$L2\",\"last_round_id\":1}"

echo "== 9. worker-2 leave，与候补 worker-3 组成新一轮 =="
curl -sS "$BASE/leave" -H 'content-type: application/json' -d "{\"lease_id\":\"$L2\"}" \
  | J '"event=" + d["event"] + " new_round=" + str(d["group"]["round_id"]) + " ranks=" + str(d["group"]["rank_by_instance"])'
wait $WPID
echo "-- worker-3 挂起的等组请求被唤醒："
cat /tmp/wait3.json | J '"event=" + d["event"] + " round=" + str(d["group"]["round_id"])'

echo "== 10. 迟到旧轮请求（last_round_id=1）-> 409 stale_round =="
W4=$(curl -sS "$BASE/checkin" -H 'content-type: application/json' \
  -d '{"instance_id":"worker-4","address":"10.0.0.4:7000"}')
L4=$(echo "$W4" | J 'd["lease_id"]')
curl -sS -w '\nhttp=%{http_code}\n' "$BASE/wait" -H 'content-type: application/json' \
  -d "{\"lease_id\":\"$L4\",\"last_round_id\":1}"

echo "== 11. 状态总览 =="
curl -sS "$BASE/status" | python3 -m json.tool
