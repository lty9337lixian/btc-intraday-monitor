#!/bin/zsh
set -eu
cd -- "${0:A:h}"
umask 077
mkdir -p runtime/live
if [[ ! -x .venv/bin/python ]]; then
  print "需要先用 Python 3.12 安装项目依赖。参见 README.md。"
  exit 1
fi
print "只读 BTCUSDT 试采，最长 24 小时。使用浏览器访问 http://127.0.0.1:8769/"
print "同一端口只能运行一次。按 Ctrl+C 或运行 stop.command 可提前停止本轮。"
exec .venv/bin/python -B -m monitor.run --seconds 86400
