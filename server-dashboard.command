#!/bin/zsh
set -eu
cd -- "${0:A:h}"
source deploy/client.zsh
# A ControlMaster socket can survive a broken route after sleep. Probe only this tunnel.
if btc_dashboard_open && ! /usr/bin/curl --noproxy '*' --max-time 12 --compressed -fs -o /dev/null http://127.0.0.1:8769/api/state; then
  print "已有看板通道无响应，正在重连。本操作不重启服务器。"
  /usr/bin/ssh "${btc_opts[@]}" -S "$btc_sock" -O exit "$target" >/dev/null 2>&1 || true
fi
if ! btc_dashboard_open; then
  /usr/bin/ssh "${btc_opts[@]}" -o ExitOnForwardFailure=yes -M -S "$btc_sock" -fN \
    -L 127.0.0.1:8769:127.0.0.1:8769 "$target" || {
      print -u2 "看板连接失败。请检查网络、SSH 或本机 8769 端口占用情况。"
      exit 1
    }
fi
set -o pipefail
/usr/bin/curl --noproxy '*' --max-time 15 --compressed -fsS http://127.0.0.1:8769/api/state | \
 .venv/bin/python -I -B -c '
import json,sys
d=json.load(sys.stdin)
if not d.get("run",{}).get("continuous"):
    sys.exit("当前页面并非服务器持续采集模式，请检查端口。")
if not d.get("running"):
    sys.exit("看板已连接，但采集心跳过期。请检查服务器状态。")
print("服务器采集器在线，已有", d["counts"][0], "次判定。")
'
print "请用浏览器查看 http://127.0.0.1:8769/ ，页面顶部应显示「服务器持续采集」。"
print "可以关闭终端。Mac 关机只影响看板连接，不影响服务器采集。"
