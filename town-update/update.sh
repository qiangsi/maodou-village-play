#!/usr/bin/env bash
# 毛豆镇更新（town-2026-12-25.3）：换 index.html（毛豆镇品牌加载页）+ index.pck(+gz)，wasm/js 不动
# 缓存头在 Caddy 配置里（html/pck no-cache、wasm immutable），本脚本不改配置
set -euo pipefail
DEST="/opt/maodou-village/www/town"
BASE="https://cdn.jsdelivr.net/gh/qiangsi/maodou-village-play@72cca1b5619db6f3350030f0dab120e781db9406/town-update"
EXPECTED_SIZE=3544440
EXPECTED_SHA256=77aca8223cbd989fcd5116804b7e03de303f3822f9132580888935cb0ab7b32d
HTML_SHA256=b64b60b5807f5b7bec4feafd93ab9facab2f839b3ecffb9a0a40cbbafecc3e09
TMP="$(mktemp)"; TMPH="$(mktemp)"
trap 'rm -f "$TMP" "$TMPH"' EXIT
curl --http1.1 -fsSL --connect-timeout 15 --max-time 900 \
  "$BASE/index.pck.b64" | base64 -d > "$TMP"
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
echo "Done http://1.94.255.126/town/ (town-2026-12-25.3)"
