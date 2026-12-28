#!/bin/zsh
set -eu
cd -- "${0:A:h}"
umask 077
if [[ ! -x .venv/bin/python ]]; then
  print "项目虚拟环境缺失，请先按 README.md 安装依赖。"
  exit 1
fi
print "正在校验封存样本。只读本机历史，不连接采集服务。"
exec .venv/bin/python -B -m monitor.phase6b.server
