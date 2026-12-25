#!/usr/bin/env bash
# 毛豆镇更新（town-2026-12-25.11）：换 index.html（毛豆镇品牌加载页）+ index.pck(+gz)，wasm/js 不动
# pck 以分片推送（整包 b64 约 5.8MB 经 GitHub MCP 推会 413）：逐片下载拼接后校验。
# 缓存头在 Caddy 配置里（html/pck no-cache、wasm immutable），本脚本不改配置
set -euo pipefail
DEST="/opt/maodou-village/www/town"
BASE="https://cdn.jsdelivr.net/gh/qiangsi/maodou-village-play@main/town-update"
EXPECTED_SIZE=4436576
EXPECTED_SHA256=17768f93d7ff6f4c3a00ca672f28b544e152d0e5f143c4f113718aab85dca506
HTML_SHA256=184d8047f915d23fdf893122b680de0809916d33ac8ecb0165bb224905f963b5
PARTS="index.pck.b64.part-aa index.pck.b64.part-ab index.pck.b64.part-ac"
TMP="$(mktemp)"; TMPH="$(mktemp)"; TMPB="$(mktemp)"
trap 'rm -f "$TMP" "$TMPH" "$TMPB"' EXIT
: > "$TMPB"
for part in $PARTS; do
  curl --http1.1 -fsSL --connect-timeout 15 --max-time 900 \
    "$BASE/$part" >> "$TMPB"
done
base64 -d "$TMPB" > "$TMP"
curl --http1.1 -fsSL --connect-timeout 15 --max-time 120 \
  "$BASE/index.html" > "$TMPH"
SIZE="$(stat -c %s "$TMP")"
echo "pck size: $SIZE (expected $EXPECTED_SIZE)"
[ "$SIZE" = "$EXPECTED_SIZE" ] || { echo "ERROR: pck size mismatch" >&2; exit 1; }
echo "$EXPECTED_SHA256  $TMP" | sha256sum -c -
echo "$HTML_SHA256  $TMPH" | sha256sum -c -
grep -q "毛豆镇加载中" "$TMPH" || { echo "ERROR: html 不是毛豆镇加载页" >&2; exit 1; }
install -m 644 "$TMP" "$DEST/index.pck"
install -m 644 "$TMPH" "$DEST/index.html"
gzip -9 -c "$DEST/index.pck" > "$DEST/index.pck.gz"
gzip -9 -c "$DEST/index.html" > "$DEST/index.html.gz"
chmod a+r "$DEST/index.pck" "$DEST/index.pck.gz" "$DEST/index.html" "$DEST/index.html.gz"
for p in town/index.html town/index.pck town/index.wasm; do
  echo "$p $(curl -s -o /dev/null -w '%{http_code}' "http://127.0.0.1/$p")"
done
curl -s -I "http://127.0.0.1/town/index.html" | grep -i "cache-control" || true
echo "Done http://1.94.255.126/town/ (town-2026-12-25.11)"
