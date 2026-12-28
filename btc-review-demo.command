#!/bin/zsh -f
set -eu
cd -- "${0:A:h}"
umask 077
print 'BTC 每日复盘 · 封存样本演示'
print '这次只读本机 6B 历史原卡。演示日记退出后释放，不要填写个人内容。'
print '请等到 Running on 出现，再打开 http://127.0.0.1:8777/ 。按 Control-C 退出。'
exec .venv/bin/python -B -m docs.runbooks.phase6c_20261225.trial
