#!/usr/bin/env bash
# 毛豆村联机服务端部署（华为云 ECS，Ubuntu/Debian 优先）
# 用法：bash deploy.sh <公网IP>   例：bash deploy.sh 1.2.3.4
# 效果：Node 服务端 systemd 常驻 8765；Caddy 反代 wss://<IP连字符>.sslip.io -> 127.0.0.1:8765（自动 HTTPS 证书）
set -euo pipefail
IP="${1:?用法: bash deploy.sh <公网IP>}"
HOST="$(echo "$IP" | tr . -).sslip.io"
echo "== 目标域名: $HOST =="

if ! command -v node >/dev/null; then
  echo "== 安装 Node.js 22 =="
  curl -fsSL https://deb.nodesource.com/setup_22.x | sudo -E bash -
  sudo apt-get install -y nodejs
fi
node -v

echo "== 安装服务端到 /opt/maodou-village =="
sudo mkdir -p /opt/maodou-village
# 三期账号数据文件：systemd User=nobody 需可写（目录+文件 chown nobody，权限 600）
sudo touch /opt/maodou-village/maodou-data.json
sudo chown nobody:nogroup /opt/maodou-village /opt/maodou-village/maodou-data.json 2>/dev/null || sudo chown nobody /opt/maodou-village /opt/maodou-village/maodou-data.json
sudo chmod 700 /opt/maodou-village; sudo chmod 600 /opt/maodou-village/maodou-data.json
sudo cp "$(dirname "$0")/server.mjs" /opt/maodou-village/server.mjs

sudo tee /etc/systemd/system/maodou-village.service >/dev/null <<UNIT
[Unit]
Description=Maodou Village game server
After=network.target
[Service]
ExecStart=$(command -v node) /opt/maodou-village/server.mjs
Environment=PORT=8765
Environment=MAODOU_DATA=/opt/maodou-village/maodou-data.json
Restart=always
RestartSec=3
User=nobody
[Install]
WantedBy=multi-user.target
UNIT
sudo systemctl daemon-reload
sudo systemctl enable --now maodou-village
sleep 1
sudo systemctl --no-pager status maodou-village | head -5

if ! command -v caddy >/dev/null; then
  echo "== 安装 Caddy =="
  sudo apt-get install -y debian-keyring debian-archive-keyring apt-transport-https curl gnupg
  curl -1sLf 'https://dl.cloudsmith.io/public/caddy/stable/gpg.key' | sudo gpg --dearmor -o /usr/share/keyrings/caddy-stable-archive-keyring.gpg
  curl -1sLf 'https://dl.cloudsmith.io/public/caddy/stable/debian.deb.txt' | sudo tee /etc/apt/sources.list.d/caddy-stable.list
  sudo apt-get update && sudo apt-get install -y caddy
fi

echo "== 配置 Caddy 反代 $HOST =="
sudo tee /etc/caddy/Caddyfile >/dev/null <<CADDY
$HOST {
    reverse_proxy 127.0.0.1:8765
}
CADDY
sudo systemctl restart caddy
sleep 2
echo "== 完成 =="
echo "联机地址: wss://$HOST"
echo "测试链接: https://qiangsi.github.io/maodou-village-play/?server=wss://$HOST"
