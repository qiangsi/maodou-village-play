#!/usr/bin/env bash
set -euo pipefail
BASE="https://cdn.jsdelivr.net/gh/qiangsi/maodou-village-play@main/town-dist"
PARTS_DIR="/tmp/town-parts"; ZIP="/tmp/godot-town.zip"; DEST="/opt/maodou-village/www/town"
mkdir -p "$PARTS_DIR" "$DEST"
curl -fsSL --max-time 60 -o "$PARTS_DIR/manifest.txt" "$BASE/manifest.txt"
PARTS="$(grep -E '^parts=' "$PARTS_DIR/manifest.txt" | cut -d= -f2)"
SHA256="$(grep -E '^sha256=' "$PARTS_DIR/manifest.txt" | cut -d= -f2)"
SIZE="$(grep -E '^size=' "$PARTS_DIR/manifest.txt" | cut -d= -f2)"
echo "Downloading $PARTS parts in parallel..."
seq 0 $((PARTS-1)) | xargs -P 8 -I{} bash -c '
  name=$(printf "part-%02d.txt" {})
  f="'"$PARTS_DIR"'/$name"
  if [ -s "$f" ] && [ "$(stat -c %s "$f")" -ge 699000 ]; then echo "skip $name"; exit 0; fi
  for a in 1 2 3 4 5; do
    curl -fsSL --max-time 90 --speed-limit 1024 --speed-time 20 -o "$f" "'"$BASE"'/$name" && { echo "ok $name"; exit 0; }
    echo "retry $name $a"; sleep 2
  done
  echo "FAIL $name"; exit 1
'
cat "$PARTS_DIR"/part-*.txt | base64 -d > "$ZIP"
[ "$(stat -c %s "$ZIP")" = "$SIZE" ] || { echo "size mismatch"; exit 1; }
echo "$SHA256  $ZIP" | sha256sum -c -
unzip -o "$ZIP" -d "$DEST"
for p in town/index.html town/index.wasm; do echo "$p $(curl -s -o /dev/null -w '%{http_code}' http://127.0.0.1/$p)"; done
echo "Done http://1.94.255.126/town/"
