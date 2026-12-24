#!/usr/bin/env bash
# Install Maodou Town (Godot) build town-2026-12-24.2 into www/town/
set -euo pipefail
BASE="https://cdn.jsdelivr.net/gh/qiangsi/maodou-village-play@main/town-dist2"
PARTS_DIR="/tmp/town-parts2"
ZIP="/tmp/godot-town2.zip"
DEST="/opt/maodou-village/www/town"
mkdir -p "$PARTS_DIR" "$DEST"

curl -fsSL --connect-timeout 15 --max-time 60 -o "$PARTS_DIR/manifest.txt" "$BASE/manifest.txt"
PARTS="$(sed -n 's/^parts=//p' "$PARTS_DIR/manifest.txt")"
SHA256="$(sed -n 's/^sha256=//p' "$PARTS_DIR/manifest.txt")"
SIZE="$(sed -n 's/^size=//p' "$PARTS_DIR/manifest.txt")"
[ -n "$PARTS" ] && [ -n "$SHA256" ] && [ -n "$SIZE" ] || { echo "bad manifest"; exit 1; }

echo "Downloading $PARTS parts (parallel 4)..."
seq 0 $((PARTS - 1)) | xargs -P 4 -I{} bash -c '
  name=$(printf "part-%02d.txt" {})
  f="'"$PARTS_DIR"'/$name"
  if [ -s "$f" ] && [ "$(stat -c %s "$f")" -ge 699000 ]; then echo "skip $name"; exit 0; fi
  for attempt in 1 2 3 4 5; do
    if curl -fsSL --connect-timeout 15 --max-time 120 -o "$f" "'"$BASE"'/$name"; then
      echo "ok $name"; exit 0
    fi
    echo "retry $name $attempt"; sleep 2
  done
  echo "FAIL $name"; exit 1
'

cat "$PARTS_DIR"/part-*.txt | base64 -d > "$ZIP"
[ "$(stat -c %s "$ZIP")" = "$SIZE" ] || { echo "size mismatch"; exit 1; }
echo "$SHA256  $ZIP" | sha256sum -c -

unzip -o "$ZIP" -d "$DEST"
# Flatten a nested godot-town/ folder if the zip ever contains one
if [ -f "$DEST/godot-town/index.html" ]; then
  mv "$DEST"/godot-town/* "$DEST"/
  rmdir "$DEST/godot-town" 2>/dev/null || true
fi
chmod -R a+rX "$DEST"

for p in town/index.html town/index.wasm; do
  echo "$p $(curl -s -o /dev/null -w '%{http_code}' "http://127.0.0.1/$p")"
done
echo "Done http://1.94.255.126/town/"
