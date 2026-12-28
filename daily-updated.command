#!/bin/zsh
set -eu
cd -- "${0:A:h}"
umask 077
if [[ ! -x .venv/bin/python ]]; then
  print "项目虚拟环境缺失，请先按 README.md 安装依赖。"
  exit 1
fi
print "正在读取已发布的每日复盘。只使用本机行情和独立日记。"
exec .venv/bin/python -B -m monitor.phase6c.server
