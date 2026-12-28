# Sourced from the project root. Local destination is kept outside the code package.
umask 077
if [[ ! -r runtime/server/destination ]]; then
  print -u2 "本机尚未配置服务器目标。"
  exit 1
fi
IFS= read -r target < runtime/server/destination
if ! [[ "$target" =~ '^admin@[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+$' ]]; then
  print -u2 "服务器目标格式无效。"
  exit 1
fi
btc_sock="$PWD/runtime/server/dashboard.sock"
btc_opts=(-o BatchMode=yes -o StrictHostKeyChecking=yes -o IdentitiesOnly=yes
          -o ConnectTimeout=10 -o ServerAliveInterval=15 -o ServerAliveCountMax=2
          -o ForwardAgent=no -o ForwardX11=no -i "$HOME/.ssh/id_ed25519")
function btc_dashboard_open {
  /usr/bin/ssh "${btc_opts[@]}" -S "$btc_sock" -O check "$target" >/dev/null 2>&1
}
