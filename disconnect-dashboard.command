#!/bin/zsh
set -eu
cd -- "${0:A:h}"
source deploy/client.zsh
if btc_dashboard_open; then
  /usr/bin/ssh "${btc_opts[@]}" -S "$btc_sock" -O exit "$target"
fi
print "本机看板通道已关闭，服务器会继续采集。"
