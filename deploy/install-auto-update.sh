#!/usr/bin/env bash
# 毛豆村 · 自动更新一次性安装（root 运行，经 VNC 粘贴一条命令执行）
#
# 用法：install-auto-update.sh <当前已部署的 commit SHA>
#   当前 SHA 写入 .deployed-sha，避免装完立刻误触发一次更新。
# 下发方式：本脚本与 auto-update.sh / service / timer 都在公开仓
# deploy/ 目录（无敏感信息），从 jsDelivr 拉取。可用环境变量
# MAODOU_DEPLOY_REF 固定拉取的 ref（默认 main；推仓后也可钉 commit SHA）。
set -eu

CURRENT_SHA="${1:-}"
if ! printf '%s' "$CURRENT_SHA" | grep -Eq '^[0-9a-f]{40}$'; then
  echo "用法: $0 <当前已部署的40位commit SHA>" >&2
  exit 1
fi
if [ "$(id -u)" -ne 0 ]; then
  echo "需要 root 运行" >&2
  exit 1
fi

BASE=/opt/maodou-village
REF="${MAODOU_DEPLOY_REF:-main}"
CDN="https://cdn.jsdelivr.net/gh/qiangsi/maodou-village-play@${REF}/deploy"

mkdir -p "$BASE/www"
curl -fsSL --max-time 180 -o "$BASE/auto-update.sh" "$CDN/auto-update.sh"
chmod 755 "$BASE/auto-update.sh"
bash -n "$BASE/auto-update.sh"
curl -fsSL --max-time 180 -o /etc/systemd/system/maodou-auto-update.service \
  "$CDN/maodou-auto-update.service"
curl -fsSL --max-time 180 -o /etc/systemd/system/maodou-auto-update.timer \
  "$CDN/maodou-auto-update.timer"

printf '%s\n' "$CURRENT_SHA" > "$BASE/.deployed-sha"
touch /var/log/maodou-auto-update.log

systemctl daemon-reload
systemctl enable --now maodou-auto-update.timer

echo "安装完成。当前已部署 SHA: $CURRENT_SHA"
systemctl --no-pager status maodou-auto-update.timer | head -n 6 || true
echo "停用: systemctl disable --now maodou-auto-update.timer"
echo "日志: /var/log/maodou-auto-update.log"
