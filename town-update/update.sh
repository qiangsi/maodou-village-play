#!/usr/bin/env bash
# 毛豆镇 pck-only 更新（town-2026-12-24.12）：只换 index.pck(+gz)，wasm/js/html 不动
set -euo pipefail
DEST="/opt/maodou-village/www/town"
EXPECTED_SIZE=3537784
EXPECTED_SHA256=3a02d6c936a6d1cc7264cf603c285e188f94bd12366bc683a0d41b146753e5e8
TMP="$(mktemp)"
curl -fsSL --connect-timeout 15 --max-time 900 \
  "https://raw.githubusercontent.com/qiangsi/maodou-village-play/main/town-update/index.pck.b64" \
  | base64 -d > "$TMP"
SIZE="$(stat -c %s "$TMP")"
echo "pck size: $SIZE (expected $EXPECTED_SIZE)"
[ "$SIZE" = "$EXPECTED_SIZE" ] || { echo "ERROR: size mismatch" >&2; exit 1; }
echo "$EXPECTED_SHA256  $TMP" | sha256sum -c -
install -m 644 "$TMP" "$DEST/index.pck"
gzip -9 -c "$DEST/index.pck" > "$DEST/index.pck.gz"
chmod a+r "$DEST/index.pck" "$DEST/index.pck.gz"
rm -f "$TMP"
for p in town/index.html town/index.pck town/index.wasm; do
  echo "$p $(curl -s -o /dev/null -w '%{http_code}' "http://127.0.0.1/$p")"
done
echo "Done http://1.94.255.126/town/ (town-2026-12-24.12)"
