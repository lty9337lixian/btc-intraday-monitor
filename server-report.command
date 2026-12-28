#!/bin/zsh
set -euo pipefail
cd -- "${0:A:h}"
source deploy/client.zsh
/usr/bin/ssh "${btc_opts[@]}" -o ClearAllForwardings=yes -T "$target" 'bash -se' <<'BTC_REPORT' | .venv/bin/python -I -B deploy/print_status.py
set -euo pipefail
curl --noproxy '*' --max-time 5 -fsS http://127.0.0.1:8769/api/state
printf '\n'
folder=/var/lib/btc-intraday/live/reports
latest=$(sudo -n /usr/bin/find "$folder" -maxdepth 1 -type f -name 'quality-*.json' -printf '%f\n' | sort | tail -1)
if [[ "$latest" =~ ^quality-[0-9]+\.json$ ]]; then
  sudo -n /usr/bin/cat -- "$folder/$latest"
fi
BTC_REPORT
