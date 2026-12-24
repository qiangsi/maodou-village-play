#!/usr/bin/env bash
# Install Maodou Town (Godot) into /opt/maodou-village/www/town/
# Run as root on the server. Source: jsDelivr mirror of the public repo.
set -euo pipefail

BASE="https://cdn.jsdelivr.net/gh/qiangsi/maodou-village-play@main/town-dist"
PARTS_DIR="/tmp/town-parts"
ZIP="/tmp/godot-town.zip"
DEST="/opt/maodou-village/www/town"

mkdir -p "$PARTS_DIR" "$DEST"

echo "Fetching manifest..."
curl -fsSL -o "$PARTS_DIR/manifest.txt" "$BASE/manifest.txt"
cat "$PARTS_DIR/manifest.txt"

PARTS="$(grep -E '^parts=' "$PARTS_DIR/manifest.txt" | cut -d= -f2)"
SHA256="$(grep -E '^sha256=' "$PARTS_DIR/manifest.txt" | cut -d= -f2)"
SIZE="$(grep -E '^size=' "$PARTS_DIR/manifest.txt" | cut -d= -f2)"

if [ -z "${PARTS:-}" ] || [ -z "${SHA256:-}" ] || [ -z "${SIZE:-}" ]; then
  echo "ERROR: manifest.txt is incomplete" >&2
  exit 1
fi

echo "Downloading $PARTS parts from jsDelivr..."
i=0
while [ "$i" -lt "$PARTS" ]; do
  name="$(printf 'part-%02d.txt' "$i")"
  echo "  $name"
  curl -fsSL --retry 3 --retry-delay 2 -o "$PARTS_DIR/$name" "$BASE/$name"
  i=$((i + 1))
done

echo "Reassembling zip..."
# Parts are base64 slices with no newlines; concatenate in name order.
cat "$PARTS_DIR"/part-*.txt | base64 -d > "$ZIP"

ACTUAL_SIZE="$(stat -c %s "$ZIP")"
echo "zip size: $ACTUAL_SIZE (expected $SIZE)"
if [ "$ACTUAL_SIZE" != "$SIZE" ]; then
  echo "ERROR: size mismatch" >&2
  exit 1
fi

echo "Verifying sha256..."
echo "$SHA256  $ZIP" | sha256sum -c -

echo "Extracting to $DEST ..."
unzip -o "$ZIP" -d "$DEST"

echo "Checking local HTTP..."
for path in town/index.html town/index.wasm; do
  code="$(curl -s -o /dev/null -w '%{http_code}' "http://127.0.0.1/$path")"
  echo "  http://127.0.0.1/$path -> $code"
done

echo "Done. Maodou Town: http://1.94.255.126/town/"
