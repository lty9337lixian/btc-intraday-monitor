#!/bin/zsh -f
set -eu
umask 077
cd -- "${0:A:h}"
print 'BTC 日内监控 · 本机留存状态（只查看，不连接服务器）'
if [[ -d runtime/phase5f_20261225/receipts ]]; then
  .venv/bin/python -B -m monitor.phase5f.daily --summary
else
  print '本机还没有正式归档记录。'
fi
print '按回车关闭。'
read -r
