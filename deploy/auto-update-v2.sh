#!/usr/bin/env bash
# 毛豆村+毛豆镇 · 服务器自动更新 v2（root 运行，由 maodou-auto-update.timer 每 2 分钟调用）
# v2 新增：镇版 town-update/{manifest.txt,index.pck.b64(.part-* 分片),index.html} 同步到 www/town，
# 25.11 起 pck 以分片推送（整包 b64 约 5.8MB 经 GitHub MCP 推会 413，分片每片 2.9MB）：
# manifest 带 PCK_PARTS=逗号分隔分片名时逐片下载拼接；无此字段回退整包 index.pck.b64。
# 注意：本脚本更新需在服务器上手动安装一次（install-auto-update.sh），之后镇版才走分片；
# 安装前旧脚本拉整包与新 manifest sha 不符会保留旧版重试，不会回滚/损坏。
# 按 manifest 校验 size/sha256 后才覆盖并 gzip；镇版失败只记日志保留旧版，不影响村版，
# 下个周期重试（.town-deployed-sha 未更新）。镇版更新从此只需推公开仓，不再借电脑走 VNC。
#
# 原理：查公开仓 qiangsi/maodou-village-play 的 main 最新 commit SHA，
# 与 /opt/maodou-village/.deployed-sha 对比；不同才经 jsDelivr @SHA 拉
# server.mjs / index.html / admin.html，校验全过才覆盖并重启服务。
# 任何一步失败都保留旧版、只记日志，下个周期重试。
# 数据文件 maodou-data.json 永不触碰。
#
# 查 SHA 的方式（按序尝试）：
#   1) git ls-remote —— 只取引用、无 API 限流（服务器装有 git 时）
#   2) GitHub API 未认证 —— 限流 60 次/时/IP；每 2 分钟一次 = 30 次/时，
#      在限额内，且该 IP 只有本脚本在用
#   jsDelivr data API 对分支返回 version:null（2026-12-24 实测），不能用。
# 文件下载走 jsDelivr @SHA：国内服务器拉 GitHub raw 不稳，jsDelivr 已实测
# 可达，且带 SHA 避缓存。
set -u

BASE="${MAODOU_UPDATE_BASE:-/opt/maodou-village}"
LOG="${MAODOU_UPDATE_LOG:-/var/log/maodou-auto-update.log}"
LOCK="${MAODOU_UPDATE_LOCK:-/var/lock/maodou-auto-update.lock}"
REPO="${MAODOU_UPDATE_REPO:-qiangsi/maodou-village-play}"
BRANCH="${MAODOU_UPDATE_BRANCH:-main}"
CDN_BASE="${MAODOU_UPDATE_CDN_BASE:-https://cdn.jsdelivr.net/gh/${REPO}}"
SYSTEMCTL="${MAODOU_UPDATE_SYSTEMCTL:-systemctl}"
NODE_BIN="${MAODOU_UPDATE_NODE:-node}"
SHA_FILE="$BASE/.deployed-sha"
TOWN_SHA_FILE="$BASE/.town-deployed-sha"
TOWN_DEST="${MAODOU_TOWN_DEST:-$BASE/www/town}"
SERVICE="maodou-village"

log() {
  local line="[$(date '+%F %T %Z')] $*"
  echo "$line"
  # 日志超 1MB 时截断保留最后 500 行（简单轮转）
  if [ -f "$LOG" ] && [ "$(stat -c%s "$LOG" 2>/dev/null || echo 0)" -gt 1048576 ]; then
    tail -n 500 "$LOG" > "$LOG.tmp" 2>/dev/null && mv "$LOG.tmp" "$LOG"
  fi
  echo "$line" >> "$LOG" 2>/dev/null || true
}

# 并发锁：上一次还没跑完就直接退出
exec 9>"$LOCK" || { echo "无法打开锁文件 $LOCK" >&2; exit 1; }
if ! flock -n 9; then
  exit 0
fi

latest_sha() {
  # 测试钩子：MAODOU_UPDATE_SHA_CMD 输出一行 SHA
  if [ -n "${MAODOU_UPDATE_SHA_CMD:-}" ]; then
    eval "$MAODOU_UPDATE_SHA_CMD" 2>/dev/null | head -n 1 | tr -d '[:space:]'
    return
  fi
  local sha=""
  if command -v git >/dev/null 2>&1; then
    sha="$(GIT_TERMINAL_PROMPT=0 timeout 30 git ls-remote \
      "https://github.com/${REPO}.git" "refs/heads/${BRANCH}" 2>/dev/null \
      | awk 'NR==1{print $1}')"
  fi
  if ! printf '%s' "$sha" | grep -Eq '^[0-9a-f]{40}$'; then
    sha="$(curl -fsS --max-time 30 \
      -H 'Accept: application/vnd.github+json' \
      "https://api.github.com/repos/${REPO}/commits/${BRANCH}" 2>/dev/null \
      | sed -n 's/.*"sha"[[:space:]]*:[[:space:]]*"\([0-9a-f]\{40\}\)".*/\1/p' \
      | head -n 1)"
  fi
  printf '%s' "$sha"
}

CURRENT="$(tr -d '[:space:]' < "$SHA_FILE" 2>/dev/null || true)"
LATEST="$(latest_sha)"

if ! printf '%s' "$LATEST" | grep -Eq '^[0-9a-f]{40}$'; then
  log "查最新 SHA 失败（网络或限流），保留当前版本 ${CURRENT:-未知}，下周期重试"
  exit 0
fi

TOWN_CURRENT="$(tr -d '[:space:]' < "$TOWN_SHA_FILE" 2>/dev/null || true)"
if [ "$LATEST" = "$CURRENT" ] && [ "$LATEST" = "$TOWN_CURRENT" ]; then
  exit 0  # 村镇都已是最新，静默退出不刷日志
fi

TMP="$(mktemp -d "$BASE/.update-tmp.XXXXXX")" || { log "建临时目录失败"; exit 1; }
trap 'rm -rf "$TMP"' EXIT
fetch() {  # $1=仓内路径 $2=临时文件名
  curl -fsSL --max-time 900 -o "$TMP/$2" "$CDN_BASE@$LATEST/$1"
}

# ---------- 毛豆镇同步（独立于村版，失败不回滚村版） ----------
sync_town() {
  [ "$LATEST" = "$TOWN_CURRENT" ] && return 0
  fetch town-update/manifest.txt town-manifest.txt || { log "镇版更新失败：下载 manifest.txt；保留旧版，下周期重试"; return 1; }
  local T_VERSION T_SIZE T_PCK_SHA T_HTML_SHA T_PARTS
  T_VERSION="$(sed -n 's/^VERSION=//p' "$TMP/town-manifest.txt" | head -n1)"
  T_SIZE="$(sed -n 's/^PCK_SIZE=//p' "$TMP/town-manifest.txt" | head -n1)"
  T_PCK_SHA="$(sed -n 's/^PCK_SHA256=//p' "$TMP/town-manifest.txt" | head -n1)"
  T_HTML_SHA="$(sed -n 's/^HTML_SHA256=//p' "$TMP/town-manifest.txt" | head -n1)"
  T_PARTS="$(sed -n 's/^PCK_PARTS=//p' "$TMP/town-manifest.txt" | head -n1 | tr -d '[:space:]')"
  if ! printf '%s' "$T_SIZE" | grep -Eq '^[0-9]+$' || ! printf '%s' "$T_PCK_SHA" | grep -Eq '^[0-9a-f]{64}$' || ! printf '%s' "$T_HTML_SHA" | grep -Eq '^[0-9a-f]{64}$'; then
    log "镇版更新失败：manifest 字段不合法（VERSION=$T_VERSION）；保留旧版"; return 1
  fi
  if [ -n "$T_PARTS" ]; then
    # 分片拼接：分片名只许 [A-Za-z0-9._-]，防 manifest 注入路径
    : > "$TMP/town.pck.b64"
    local part
    for part in $(printf '%s' "$T_PARTS" | tr ',' ' '); do
      if ! printf '%s' "$part" | grep -Eq '^[A-Za-z0-9._-]+$'; then
        log "镇版更新失败：PCK_PARTS 分片名不合法（$part）；保留旧版"; return 1
      fi
      fetch "town-update/$part" "town-part.b64" || { log "镇版更新失败：下载分片 $part；保留旧版，下周期重试"; return 1; }
      cat "$TMP/town-part.b64" >> "$TMP/town.pck.b64"
    done
  else
    fetch town-update/index.pck.b64 town.pck.b64 || { log "镇版更新失败：下载 index.pck.b64；保留旧版，下周期重试"; return 1; }
  fi
  fetch town-update/index.html town-index.html || { log "镇版更新失败：下载 index.html；保留旧版，下周期重试"; return 1; }
  base64 -d "$TMP/town.pck.b64" > "$TMP/town.pck" 2>/dev/null || { log "镇版更新失败：pck base64 解码失败；保留旧版"; return 1; }
  [ "$(stat -c%s "$TMP/town.pck")" = "$T_SIZE" ] || { log "镇版更新失败：pck size 不符；保留旧版"; return 1; }
  echo "$T_PCK_SHA  $TMP/town.pck" | sha256sum -c - >/dev/null 2>&1 || { log "镇版更新失败：pck sha256 不符；保留旧版"; return 1; }
  echo "$T_HTML_SHA  $TMP/town-index.html" | sha256sum -c - >/dev/null 2>&1 || { log "镇版更新失败：index.html sha256 不符；保留旧版"; return 1; }
  grep -q "毛豆镇加载中" "$TMP/town-index.html" || { log "镇版更新失败：index.html 不是毛豆镇加载页；保留旧版"; return 1; }
  mkdir -p "$TOWN_DEST" "$BASE/.prev-town"
  cp -f "$TOWN_DEST/index.pck" "$BASE/.prev-town/index.pck" 2>/dev/null || true
  cp -f "$TOWN_DEST/index.html" "$BASE/.prev-town/index.html" 2>/dev/null || true
  install -m 644 "$TMP/town.pck" "$TOWN_DEST/index.pck" || { log "镇版更新失败：覆盖 index.pck"; return 1; }
  install -m 644 "$TMP/town-index.html" "$TOWN_DEST/index.html" || { log "镇版更新失败：覆盖 index.html"; return 1; }
  gzip -9 -c "$TOWN_DEST/index.pck" > "$TOWN_DEST/index.pck.gz"
  gzip -9 -c "$TOWN_DEST/index.html" > "$TOWN_DEST/index.html.gz"
  chmod a+r "$TOWN_DEST/index.pck" "$TOWN_DEST/index.pck.gz" "$TOWN_DEST/index.html" "$TOWN_DEST/index.html.gz"
  printf '%s\n' "$LATEST" > "$TOWN_SHA_FILE"
  log "镇版更新成功：$LATEST（$T_VERSION）"
  return 0
}

if [ "$LATEST" = "$CURRENT" ]; then
  sync_town; exit $?
fi
log "发现新版本 ${CURRENT:-无} -> $LATEST，开始下载校验"

fail() { log "更新失败：$1；保留旧版 ${CURRENT:-未知}"; exit 1; }

fetch server.mjs server.mjs || fail "下载 server.mjs"
fetch index.html index.html || fail "下载 index.html"
fetch admin.html admin.html || fail "下载 admin.html"

for f in server.mjs index.html admin.html; do
  [ -s "$TMP/$f" ] || fail "$f 为空"
done
"$NODE_BIN" --check "$TMP/server.mjs" 2>/dev/null || fail "server.mjs 语法校验不过"
grep -Eq "BUILD_VERSION='[^']+'" "$TMP/index.html" || fail "index.html 无 BUILD_VERSION"
VERSION="$(grep -o "BUILD_VERSION='[^']*'" "$TMP/index.html" | head -n 1)"

# 备份当前三件套，重启后不健康可回滚
mkdir -p "$BASE/.prev" "$BASE/www"
cp -f "$BASE/server.mjs" "$BASE/.prev/server.mjs" 2>/dev/null || true
cp -f "$BASE/www/index.html" "$BASE/.prev/index.html" 2>/dev/null || true
cp -f "$BASE/www/admin.html" "$BASE/.prev/admin.html" 2>/dev/null || true

install -m 644 "$TMP/server.mjs" "$BASE/server.mjs" || fail "覆盖 server.mjs"
install -m 644 "$TMP/index.html" "$BASE/www/index.html" || fail "覆盖 index.html"
install -m 644 "$TMP/admin.html" "$BASE/www/admin.html" || fail "覆盖 admin.html"

if ! "$SYSTEMCTL" restart "$SERVICE"; then
  log "重启 $SERVICE 失败，回滚旧版"
  install -m 644 "$BASE/.prev/server.mjs" "$BASE/server.mjs" 2>/dev/null || true
  install -m 644 "$BASE/.prev/index.html" "$BASE/www/index.html" 2>/dev/null || true
  install -m 644 "$BASE/.prev/admin.html" "$BASE/www/admin.html" 2>/dev/null || true
  "$SYSTEMCTL" restart "$SERVICE" || true
  exit 1
fi

sleep 2
if ! "$SYSTEMCTL" is-active --quiet "$SERVICE"; then
  log "新版启动后不健康，回滚旧版"
  install -m 644 "$BASE/.prev/server.mjs" "$BASE/server.mjs" 2>/dev/null || true
  install -m 644 "$BASE/.prev/index.html" "$BASE/www/index.html" 2>/dev/null || true
  install -m 644 "$BASE/.prev/admin.html" "$BASE/www/admin.html" 2>/dev/null || true
  "$SYSTEMCTL" restart "$SERVICE" || true
  exit 1
fi

printf '%s\n' "$LATEST" > "$SHA_FILE"
log "更新成功：$LATEST（$VERSION），服务已重启"
sync_town
exit $?
