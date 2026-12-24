#!/usr/bin/env bash
# 毛豆镇 /town/ 静态缓存 + gzip 配置脚本（服务器 root 运行）
#
# 作用：
#   不变文件 index.wasm / index.js / audio worklet / 图标
#     -> Cache-Control: public, max-age=31536000, immutable（浏览器本地缓存一年，不再重下 32MB wasm）
#   index.pck / index.html / /town/
#     -> Cache-Control: no-cache（每次带 ETag 重验，pck 更新即时生效，未变则 304）
#   开启 gzip，优先预压缩 .gz（Caddy: file_server precompressed；nginx: gzip_static），
#   缺失/过期的 .gz（及有 zstd 时的 .zst）由本脚本补生成。
#
# 幂等：重复运行先剥离旧的 maodou-town-cache 标记块再重写；配置无变化则不 reload。
# 失败：显眼报错 + 回滚备份配置 + reload，退出码 1。不重启游戏服（node 不动），只 reload 静态服务。
#
# 注意：immutable 文件名无哈希。将来升级 Godot 引擎导致 wasm/js 内容变化时，
# 老客户端一年内不会拉新 wasm，须换路径（如 /town2/）或改引用名，否则新 pck 配旧 wasm 可能出问题。
set -uo pipefail

TOWN_DIR="/opt/maodou-village/www/town"
WWW_DIR="/opt/maodou-village/www"
IMMUTABLE_FILES=(index.wasm index.js index.audio.worklet.js index.audio.position.worklet.js index.png index.icon.png index.apple-touch-icon.png)
REVALIDATE_FILES=(index.pck index.html)
GZ_FILES=(index.wasm index.js index.audio.worklet.js index.audio.position.worklet.js index.html index.pck)

SERVER=""
CFG=""
BACKUP=""

log() { echo "[cache] $*" >&2; }
err() { echo "[cache] ERROR: $*" >&2; }

# ---------- 预压缩文件 ----------
ensure_gz() {
  local name="$1" src="$TOWN_DIR/$1" gz="$TOWN_DIR/$1.gz"
  [ -f "$src" ] || return 0
  local src_size gz_size=""
  src_size=$(stat -c %s "$src")
  if [ -f "$gz" ]; then
    gz_size=$(gzip -l "$gz" 2>/dev/null | awk 'NR==2{print $2}')
  fi
  if [ "$gz_size" != "$src_size" ]; then
    log "生成预压缩 $name.gz（源 ${src_size}B）"
    if ! gzip -9 -c "$src" > "$gz.tmp" || ! mv "$gz.tmp" "$gz"; then
      err "gzip $name 失败"
      rm -f "$gz.tmp"
      return 1
    fi
  fi
  chmod a+r "$gz"
  if command -v zstd >/dev/null 2>&1; then
    if [ ! -f "$src.zst" ] || [ "$src" -nt "$src.zst" ]; then
      if zstd -19 -q -f "$src" -o "$src.zst" 2>/dev/null; then
        chmod a+r "$src.zst"
      else
        log "zstd $name 失败（忽略，gzip 兜底）"
      fi
    fi
  fi
  return 0
}

# ---------- 探明静态服务 ----------
detect_server() {
  log "探明 80 端口静态服务…"
  ss -tlnp 2>/dev/null | grep -E ':80[[:space:]]' || true
  local caddy_active nginx_active
  caddy_active=$(systemctl is-active caddy 2>/dev/null || true)
  nginx_active=$(systemctl is-active nginx 2>/dev/null || true)
  log "systemctl: caddy=$caddy_active nginx=$nginx_active"
  if [ "$caddy_active" = "active" ] && [ "$nginx_active" != "active" ]; then
    SERVER=caddy
  elif [ "$nginx_active" = "active" ] && [ "$caddy_active" != "active" ]; then
    SERVER=nginx
  else
    local listen
    listen=$(ss -tlnp 2>/dev/null | grep -E ':80[[:space:]]' || true)
    case "$listen" in
      *caddy*) SERVER=caddy ;;
      *nginx*) SERVER=nginx ;;
    esac
  fi
  if [ -z "$SERVER" ]; then
    err "无法判定 80 端口静态服务（caddy=$caddy_active nginx=$nginx_active），未做任何修改"
    ps aux | grep -E 'caddy|nginx' | grep -v grep || true
    return 1
  fi
  log "静态服务: $SERVER"
}

locate_config() {
  if [ "$SERVER" = "caddy" ]; then
    CFG=$(systemctl cat caddy 2>/dev/null | grep -oE -- '--config[= ][^ ]+' | head -1 | sed 's/--config[= ]//')
    CFG=${CFG:-/etc/caddy/Caddyfile}
  else
    CFG=$(grep -rl "$WWW_DIR" /etc/nginx/ 2>/dev/null | head -1)
    if [ -z "$CFG" ]; then
      CFG=$(grep -rlE '^[[:space:]]*root[[:space:]]' /etc/nginx/sites-enabled/ /etc/nginx/conf.d/ 2>/dev/null | head -1)
    fi
  fi
  if [ -z "${CFG:-}" ] || [ ! -f "$CFG" ]; then
    err "找不到 $SERVER 配置文件（CFG=${CFG:-空}），未做任何修改"
    return 1
  fi
  CFG=$(readlink -f "$CFG")
  log "配置文件: $CFG"
  if ! grep -q "$WWW_DIR" "$CFG"; then
    log "警告: 配置里没找到 $WWW_DIR，站点块可能在 import 的文件里；继续尝试，验证失败会自动回滚"
  fi
}

# ---------- 标记块剥离（幂等核心） ----------
# stdin -> stdout：删除 BEGIN..END 标记块；file_server 标记块还原为裸 file_server 行
strip_block() {
  awk '
    /# maodou-town-cache BEGIN/ { inblock=1; if ($0 ~ /BEGIN file_server/) print "\tfile_server"; next }
    /# maodou-town-cache END/   { inblock=0; next }
    !inblock { print }
  '
}

# ---------- 生成要插入的配置块 ----------
# $1 = 剥离后的配置文件（用于查重，避免重复指令导致校验失败）
gen_caddy_block() {
  local stripped="$1"
  cat <<'EOF'
	# maodou-town-cache BEGIN
	@town_immutable path /town/index.wasm /town/index.js /town/index.audio.worklet.js /town/index.audio.position.worklet.js /town/index.png /town/index.icon.png /town/index.apple-touch-icon.png
	header @town_immutable Cache-Control "public, max-age=31536000, immutable"
	@town_revalidate path /town/index.pck /town/index.html /town/
	header @town_revalidate Cache-Control "no-cache"
EOF
  if grep -qE '^[[:space:]]*encode[[:space:]]' "$stripped"; then
    log "配置已有 encode 指令，不重复添加"
  else
    printf '\tencode zstd gzip\n'
  fi
  printf '\t# maodou-town-cache END\n'
}

gen_nginx_block() {
  local stripped="$1" gs=""
  if nginx -V 2>&1 | grep -q 'http_gzip_static_module'; then
    gs=" gzip_static on;"
  else
    log "nginx 无 gzip_static 模块，靠 gzip 动态压缩"
  fi
  printf '\t# maodou-town-cache BEGIN\n'
  local f
  for f in "${IMMUTABLE_FILES[@]}"; do
    printf '\tlocation = /town/%s { add_header Cache-Control "public, max-age=31536000, immutable";%s }\n' "$f" "$gs"
  done
  for f in "${REVALIDATE_FILES[@]}"; do
    printf '\tlocation = /town/%s { add_header Cache-Control "no-cache";%s }\n' "$f" "$gs"
  done
  printf '\tlocation = /town/ { add_header Cache-Control "no-cache"; }\n'
  if grep -qE '^[[:space:]]*gzip[[:space:]]' "$stripped"; then
    log "配置已有 gzip 指令，不重复添加"
  else
    printf '\tgzip on;\n'
  fi
  if grep -qE '^[[:space:]]*gzip_types[[:space:]]' "$stripped"; then
    log "配置已有 gzip_types，不重复添加（请确认包含 application/wasm）"
  else
    printf '\tgzip_types text/html text/css application/javascript application/wasm application/json;\n'
  fi
  if ! grep -qE '^[[:space:]]*gzip_vary[[:space:]]' "$stripped"; then
    printf '\tgzip_vary on;\n'
  fi
  if ! grep -qE '^[[:space:]]*gzip_min_length[[:space:]]' "$stripped"; then
    printf '\tgzip_min_length 1024;\n'
  fi
  printf '\t# maodou-town-cache END\n'
}

# Caddy: 裸 file_server 行改成带 precompressed 的块（仅当全配置恰好一处时调用）
rewrite_file_server() {
  awk '
    /^[ \t]*file_server[ \t]*$/ {
      print "\t# maodou-town-cache BEGIN file_server"
      print "\tfile_server {"
      print "\t\tprecompressed zstd gzip"
      print "\t}"
      print "\t# maodou-town-cache END file_server"
      next
    }
    { print }
  '
}

# 把块文件插入站点块：caddy 找含 WWW_DIR 的顶层站点块，nginx 找含 WWW_DIR 的 server 块
# $1=mode(caddy|nginx) $2=块文件；stdin=剥离后的配置，stdout=新配置
insert_block() {
  awk -v mode="$1" -v blockfile="$2" -v www="$WWW_DIR" '
    { lines[++n] = $0 }
    END {
      depth = 0; nblocks = 0; target = 0
      for (i = 1; i <= n; i++) {
        line = lines[i]
        is_start = 0
        if (mode == "caddy") {
          if (depth == 0 && line ~ /\{/ && line !~ /^[ \t]*\(/ && line !~ /^[ \t]*\{[ \t]*$/) is_start = 1
        } else {
          if (line ~ /(^|[ \t])server[ \t]*\{/) is_start = 1
        }
        if (is_start) starts[++nblocks] = i
        if (target == 0 && index(line, www) > 0) target = i
        tmp = line; o = gsub(/\{/, "{", tmp)
        tmp = line; c = gsub(/\}/, "}", tmp)
        depth += o - c
      }
      if (nblocks == 0) exit 3
      chosen = starts[1]
      if (target > 0) for (k = 1; k <= nblocks; k++) if (starts[k] <= target) chosen = starts[k]
      for (i = 1; i <= n; i++) {
        print lines[i]
        if (i == chosen) { while ((getline b < blockfile) > 0) print b }
      }
    }
  '
}

# ---------- 校验 / reload / 回滚 ----------
validate_config() {
  if [ "$SERVER" = "caddy" ]; then
    caddy validate --config "$CFG" --adapter caddyfile
  else
    nginx -t
  fi
}

reload_server() {
  if [ "$SERVER" = "caddy" ]; then
    systemctl reload caddy 2>/dev/null || caddy reload --config "$CFG" --adapter caddyfile
  else
    systemctl reload nginx 2>/dev/null || nginx -s reload
  fi
}

rollback() {
  if [ -n "$BACKUP" ] && [ -f "$BACKUP" ]; then
    err "回滚配置: $BACKUP -> $CFG"
    cat "$BACKUP" > "$CFG"
    reload_server || err "回滚后 reload 也失败，请手动检查 $SERVER（备份在 $BACKUP）"
  fi
}

fail() {
  err "$1"
  rollback
  exit 1
}

# ---------- 验证 ----------
verify() {
  local ok=1 headers code
  log "验证 headers（本机 127.0.0.1）…"
  for spec in "town/index.wasm immutable" "town/index.js immutable" "town/index.pck no-cache" "town/index.html no-cache"; do
    set -- $spec
    headers=$(curl -sI --max-time 15 "http://127.0.0.1/$1")
    echo "--- $1"
    echo "$headers" | grep -iE '^(HTTP|cache-control|content-encoding|content-length|etag):' || true
    if ! echo "$headers" | grep -qi "cache-control:.*$2"; then
      err "$1 的 Cache-Control 不含 $2"
      ok=0
    fi
  done
  log "验证 gzip（GET index.wasm，Accept-Encoding: gzip）…"
  headers=$(curl -s -D - -o /dev/null --max-time 60 -H 'Accept-Encoding: gzip' "http://127.0.0.1/town/index.wasm")
  echo "$headers" | grep -iE '^(HTTP|cache-control|content-encoding|content-length):' || true
  if ! echo "$headers" | grep -qi 'content-encoding:.*gzip'; then
    err "index.wasm 未返回 gzip Content-Encoding"
    ok=0
  fi
  for p in "" "town/"; do
    code=$(curl -s -o /dev/null -w '%{http_code}' --max-time 15 "http://127.0.0.1/$p")
    log "GET /$p -> $code"
    [ "$code" = "200" ] || { err "/$p 状态码 $code != 200"; ok=0; }
  done
  [ "$ok" = "1" ]
}

main() {
  if [ "$(id -u)" != "0" ]; then
    err "须 root 运行"
    exit 1
  fi
  [ -d "$TOWN_DIR" ] || { err "$TOWN_DIR 不存在"; exit 1; }
  local f
  for f in index.wasm index.js index.html index.pck; do
    [ -f "$TOWN_DIR/$f" ] || { err "$TOWN_DIR/$f 不存在"; exit 1; }
  done

  for f in "${GZ_FILES[@]}"; do
    ensure_gz "$f" || exit 1
  done
  ls -la "$TOWN_DIR" | grep -E 'index\.(wasm|js|pck|html)' || true

  detect_server || exit 1
  locate_config || exit 1

  local tmpdir stripped blockfile newcfg
  tmpdir=$(mktemp -d)
  stripped="$tmpdir/stripped"
  blockfile="$tmpdir/block"
  newcfg="$tmpdir/newcfg"
  strip_block < "$CFG" > "$stripped"

  if [ "$SERVER" = "nginx" ] && grep -qE 'location[[:space:]]+=[[:space:]]*/town/' "$stripped"; then
    err "配置已有 location = /town/… 精确匹配，为避免冲突不自动改，请手动合并（未做任何修改）"
    rm -rf "$tmpdir"
    exit 1
  fi

  if [ "$SERVER" = "caddy" ]; then
    gen_caddy_block "$stripped" > "$blockfile"
    local fs_count
    fs_count=$(grep -cE '^[[:space:]]*file_server[[:space:]]*$' "$stripped" || true)
    if [ "$fs_count" = "1" ]; then
      rewrite_file_server < "$stripped" > "$tmpdir/stripped2"
      mv "$tmpdir/stripped2" "$stripped"
      log "file_server 已加 precompressed zstd gzip（优先发 .gz/.zst）"
    else
      log "裸 file_server 行数=$fs_count（非 1），不改 file_server，靠 encode 动态压缩"
    fi
  else
    gen_nginx_block "$stripped" > "$blockfile"
  fi

  if ! insert_block "$SERVER" "$blockfile" < "$stripped" > "$newcfg"; then
    err "找不到可插入的站点块，未做任何修改"
    rm -rf "$tmpdir"
    exit 1
  fi

  if cmp -s "$newcfg" "$CFG"; then
    log "配置已是目标状态（幂等，无变化，不 reload）"
    rm -rf "$tmpdir"
    verify || { err "配置未变但验证失败，请人工检查"; exit 1; }
    log "Done（无变化）"
    return 0
  fi

  BACKUP="$CFG.bak-cache-$(date +%Y%m%d%H%M%S)"
  cp -a "$CFG" "$BACKUP" || { err "备份失败，未做任何修改"; rm -rf "$tmpdir"; exit 1; }
  log "已备份: $BACKUP"
  cat "$newcfg" > "$CFG"
  rm -rf "$tmpdir"

  validate_config || fail "$SERVER 配置校验失败"
  reload_server || fail "$SERVER reload 失败"
  log "$SERVER 已 reload（游戏服未动）"
  sleep 1
  verify || fail "验证未通过"
  log "Done: /town/ 缓存+gzip 已生效（备份 $BACKUP）"
}

if [ "${BASH_SOURCE[0]:-}" = "$0" ]; then
  main "$@"
fi
