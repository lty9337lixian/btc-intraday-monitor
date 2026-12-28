#!/bin/zsh
set -eu
cd -- "${0:A:h}"
umask 077
if [[ -f runtime/live/record.sqlite ]]; then
  touch runtime/live/stop.request
  print "已写入本项目的本轮停止请求。采集器运行中时将在约 5 秒内处理，后续重新启动不会继承这条请求。"
else
  print "尚无试采记录。"
fi
