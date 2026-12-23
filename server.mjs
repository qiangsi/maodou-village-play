// 毛豆村 · 一期联机服务端（零依赖，Node >= 18）
// 手写 RFC6455 WebSocket（握手/帧编解码/分片/ping-pong/close），不装任何包，
// 方便直接拷到云服务器 `node server.mjs` 运行。
//
// 权威范围：玩家加入/离开/位置广播、砍树结算（remaining/倒下/60s 重生/木材记账）、
// 共享单车占用与位置。客户端只发请求，状态以本进程内存为准（重启即重置，一期骨架）。
//
// 树木清单来源：客户端树木是固定种子确定性生成的（同种子同 ID 同位置），
// 服务端不移植生成算法（依赖道路/民房数据，移植易漂移），改为首个联机客户端
// 在 hello 里上报资源点清单，服务端校验后采纳为权威清单；之后加入的客户端
// 只收到状态快照。若客户端版本不一致导致清单不同，以先到者为准（见 README 取舍）。
import http from 'node:http';
import crypto from 'node:crypto';
import { pathToFileURL } from 'node:url';

const WS_GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';
const BOUND = 990;                 // 核心区坐标钳制（米）
const CHOP_RANGE = 6;              // 砍树距离校验（客户端 3.4，放宽容忍延迟）
const MOUNT_RANGE = 6;             // 上车距离校验（客户端 3.2）
const CHOP_COOLDOWN_MS = 350;      // 每玩家砍树最小间隔
const TREE_HP = 3;
const TREE_RESPAWN_MS = 60000;
const MOVE_TICK_MS = 100;          // 位置广播节流（10Hz 合并）
const MAX_SPEED = 16;              // m/s，骑行上限 10.5 + 余量，防瞬移
const MAX_PAYLOAD = 256 * 1024;    // 单帧上限，防滥用

// 共享单车站点：与客户端 BIKE_DOCKS 完全一致（确定性常量，两边硬编码）
const BIKE_DOCKS = [
  [3.2, 3.2, 0.6], [-336, -628, 0], [252, 472, 0.15],
  [478, 556, -0.4], [-766, -914, 1.35], [648, -296, 0],
];
function initialBikes() {
  const bikes = new Map();
  for (const [dx, dz, heading] of BIKE_DOCKS) {
    for (let i = 0; i < 3; i++) {
      const id = 'bike-' + (bikes.size + 1);
      bikes.set(id, {
        id,
        x: dx + Math.cos(heading) * (i - 1) * 1.6,
        z: dz - Math.sin(heading) * (i - 1) * 1.6,
        heading, riderId: null,
      });
    }
  }
  return bikes;
}

const clamp = (v, a, b) => Math.max(a, Math.min(b, v));
const finite = v => typeof v === 'number' && Number.isFinite(v);

/* ================= WebSocket 帧层 ================= */
function encodeFrame(opcode, payload) {
  const len = payload.length;
  let header;
  if (len < 126) { header = Buffer.alloc(2); header[1] = len; }
  else if (len < 65536) { header = Buffer.alloc(4); header[1] = 126; header.writeUInt16BE(len, 2); }
  else { header = Buffer.alloc(10); header[1] = 127; header.writeBigUInt64BE(BigInt(len), 2); }
  header[0] = 0x80 | opcode; // FIN + opcode，服务端帧不掩码
  return Buffer.concat([header, payload]);
}

class WSConn {
  constructor(socket, onMessage, onClose) {
    this.socket = socket;
    this.onMessage = onMessage;
    this.onClose = onClose;
    this.buf = Buffer.alloc(0);
    this.fragOp = null;      // 分片重组中的 opcode
    this.fragParts = [];
    this.alive = true;
    this.closed = false;
    socket.on('data', d => this.feed(d));
    socket.on('end', () => this.emitClose()); // 客户端直接断 TCP（无 close 帧）时只有 end
    socket.on('close', () => this.emitClose());
    socket.on('error', () => this.emitClose());
  }
  feed(d) {
    this.buf = this.buf.length ? Buffer.concat([this.buf, d]) : d;
    for (;;) {
      const frame = this.parseFrame();
      if (!frame) return;
      if (frame === 'error') { this.close(1002); return; }
      this.handleFrame(frame);
      if (this.closed) return;
    }
  }
  parseFrame() {
    const b = this.buf;
    if (b.length < 2) return null;
    const fin = (b[0] & 0x80) !== 0;
    const opcode = b[0] & 0x0f;
    const masked = (b[1] & 0x80) !== 0;
    let len = b[1] & 0x7f, off = 2;
    if (!masked) return 'error'; // RFC6455：客户端帧必须掩码
    if (len === 126) { if (b.length < off + 2) return null; len = b.readUInt16BE(off); off += 2; }
    else if (len === 127) {
      if (b.length < off + 8) return null;
      const big = b.readBigUInt64BE(off); off += 8;
      if (big > BigInt(MAX_PAYLOAD)) return 'error';
      len = Number(big);
    }
    if (len > MAX_PAYLOAD) return 'error';
    if (b.length < off + 4 + len) return null;
    const mask = b.subarray(off, off + 4); off += 4;
    const payload = Buffer.alloc(len);
    for (let i = 0; i < len; i++) payload[i] = b[off + i] ^ mask[i & 3];
    this.buf = b.subarray(off + len);
    return { fin, opcode, payload };
  }
  handleFrame({ fin, opcode, payload }) {
    if (opcode === 0x8) { // close
      if (!this.closed) { try { this.socket.write(encodeFrame(0x8, payload.subarray(0, 2))); } catch {} }
      this.socket.end(); this.emitClose(); return;
    }
    if (opcode === 0x9) { this.raw(0xA, payload); return; }        // ping -> pong
    if (opcode === 0xA) { this.alive = true; return; }              // pong
    if (opcode === 0x1 || opcode === 0x2) {
      if (fin) this.deliver(opcode, payload);
      else { this.fragOp = opcode; this.fragParts = [payload]; }
      return;
    }
    if (opcode === 0x0 && this.fragOp !== null) {                   // continuation
      this.fragParts.push(payload);
      if (fin) { const full = Buffer.concat(this.fragParts); const op = this.fragOp;
        this.fragOp = null; this.fragParts = []; this.deliver(op, full); }
      return;
    }
    this.close(1002);
  }
  deliver(opcode, payload) {
    if (opcode !== 0x1) return; // 只收文本 JSON
    let msg; try { msg = JSON.parse(payload.toString('utf8')); } catch { return; }
    if (msg && typeof msg.type === 'string') this.onMessage(msg);
  }
  raw(opcode, payload) { if (!this.closed) { try { this.socket.write(encodeFrame(opcode, payload)); } catch {} } }
  send(obj) { this.raw(0x1, Buffer.from(JSON.stringify(obj), 'utf8')); }
  ping() { this.raw(0x9, Buffer.alloc(0)); }
  close(code = 1000) {
    if (this.closed) return;
    const p = Buffer.alloc(2); p.writeUInt16BE(code);
    this.raw(0x8, p); this.socket.end(); this.emitClose();
  }
  emitClose() {
    if (this.closed) return;
    this.closed = true;
    try { this.socket.destroy(); } catch {}
    this.onClose();
  }
}

/* ================= 游戏世界（权威状态） ================= */
export function createWorld() {
  return {
    players: new Map(),   // id -> player
    trees: null,          // Map id -> {id,x,z,remaining,respawn_at}，首个 hello 采纳后非空
    bikes: initialBikes(),
    nextPlayerSeq: 1,
  };
}

function publicPlayer(p) {
  return { id: p.id, name: p.name, x: p.x, z: p.z, heading: p.heading, bikeId: p.bikeId };
}
function publicTree(t) {
  return { id: t.id, remaining: t.remaining, respawn_at: t.respawn_at,
           state: t.respawn_at ? 'gone' : 'alive' };
}
function publicBike(b) {
  return { id: b.id, x: b.x, z: b.z, heading: b.heading, riderId: b.riderId };
}

export function createGameServer({ log = console.log } = {}) {
  const world = createWorld();
  const conns = new Set();
  let dirtyMoves = new Map(); // playerId -> 最新位置，tick 时合并广播

  function broadcast(obj, exceptId = null) {
    for (const p of world.players.values())
      if (p.id !== exceptId) p.conn.send(obj);
  }

  function adoptTreeManifest(list) {
    if (world.trees || !Array.isArray(list) || list.length < 1 || list.length > 2000) return false;
    const trees = new Map();
    for (const r of list) {
      if (!r || typeof r.id !== 'string' || !/^tree-\d{1,6}$/.test(r.id)) return false;
      if (!finite(r.x) || !finite(r.z) || Math.abs(r.x) > 1000 || Math.abs(r.z) > 1000) return false;
      if (trees.has(r.id)) return false;
      trees.set(r.id, { id: r.id, x: r.x, z: r.z, remaining: TREE_HP, respawn_at: null });
    }
    world.trees = trees;
    log(`[maodou] 采纳树木清单 ${trees.size} 棵（首个联机客户端上报）`);
    return true;
  }

  function handleHello(conn, msg) {
    if (conn.player) return; // 重复 hello 忽略
    const name = String(msg.name || '村民').slice(0, 12) || '村民';
    const player = {
      id: 'p' + (world.nextPlayerSeq++),
      name,
      x: finite(msg.x) ? clamp(msg.x, -BOUND, BOUND) : 0,
      z: finite(msg.z) ? clamp(msg.z, -BOUND, BOUND) : 0,
      heading: finite(msg.heading) ? msg.heading : Math.PI,
      bikeId: null,
      // 一期访客模式：起始木材采纳客户端本地存档值，之后增减以服务端记账为准
      wood: Number.isInteger(msg.wood) && msg.wood >= 0 && msg.wood <= 100000 ? msg.wood : 0,
      lastChopAt: 0,
      lastMoveAt: Date.now(),
      conn,
    };
    conn.player = player;
    world.players.set(player.id, player);
    const adopted = adoptTreeManifest(msg.resources);
    conn.send({
      type: 'welcome', playerId: player.id, serverTime: Date.now(), wood: player.wood,
      treeManifestAdopted: adopted,
      players: [...world.players.values()].filter(p => p.id !== player.id).map(publicPlayer),
      trees: world.trees ? [...world.trees.values()].map(publicTree) : [],
      bikes: [...world.bikes.values()].map(publicBike),
    });
    broadcast({ type: 'player_join', player: publicPlayer(player) }, player.id);
    log(`[maodou] ${player.id}「${name}」加入，在线 ${world.players.size}`);
  }

  function handleMove(player, msg) {
    if (!finite(msg.x) || !finite(msg.z)) return;
    const now = Date.now();
    const dt = Math.max(0.05, (now - player.lastMoveAt) / 1000);
    const nx = clamp(msg.x, -BOUND, BOUND), nz = clamp(msg.z, -BOUND, BOUND);
    const step = Math.hypot(nx - player.x, nz - player.z);
    if (step > MAX_SPEED * dt + 2) {
      // 疑似瞬移：拉回服务端位置
      player.conn.send({ type: 'teleport', x: player.x, z: player.z, heading: player.heading });
      player.lastMoveAt = now;
      return;
    }
    player.x = nx; player.z = nz;
    if (finite(msg.heading)) player.heading = msg.heading;
    player.lastMoveAt = now;
    if (player.bikeId) {
      const b = world.bikes.get(player.bikeId);
      if (b) { b.x = nx; b.z = nz; b.heading = player.heading; }
    }
    dirtyMoves.set(player.id, {
      type: 'player_move', id: player.id, x: player.x, z: player.z,
      heading: player.heading, bikeId: player.bikeId,
    });
  }

  function handleChop(player, msg) {
    const reject = (reason, t) => player.conn.send({
      type: 'chop_rejected', resource_id: msg.resource_id, reason,
      ...(t ? publicTree(t) : {}),
    });
    if (!world.trees) return reject('no_trees');
    const t = world.trees.get(msg.resource_id);
    if (!t) return reject('unknown_tree');
    const now = Date.now();
    if (now - player.lastChopAt < CHOP_COOLDOWN_MS) return reject('cooldown', t);
    if (t.respawn_at || t.remaining <= 0) return reject('tree_gone', t);
    if (Math.hypot(player.x - t.x, player.z - t.z) > CHOP_RANGE) return reject('too_far', t);
    player.lastChopAt = now;
    t.remaining -= 1;
    let felled = false;
    if (t.remaining <= 0) {
      t.remaining = 0;
      t.respawn_at = now + TREE_RESPAWN_MS;
      felled = true;
      player.wood += 1;
      player.conn.send({ type: 'inventory', wood: player.wood });
    }
    broadcast({ type: 'resource', ...publicTree(t), by: player.id, felled });
  }

  function handleBikeMount(player, msg) {
    const b = world.bikes.get(msg.bike_id);
    const reject = reason => player.conn.send({ type: 'bike_rejected', bike_id: msg.bike_id, reason });
    if (!b) return reject('unknown_bike');
    if (player.bikeId) return reject('already_riding');
    if (b.riderId) return reject('bike_taken');
    if (Math.hypot(player.x - b.x, player.z - b.z) > MOUNT_RANGE) return reject('too_far');
    b.riderId = player.id;
    player.bikeId = b.id;
    broadcast({ type: 'bike', ...publicBike(b) });
  }

  function handleBikeDismount(player, msg) {
    const b = world.bikes.get(msg.bike_id);
    if (!b || b.riderId !== player.id) return;
    if (finite(msg.x) && finite(msg.z) &&
        Math.hypot(msg.x - player.x, msg.z - player.z) <= 5) {
      b.x = clamp(msg.x, -BOUND, BOUND); b.z = clamp(msg.z, -BOUND, BOUND);
    } else { b.x = player.x; b.z = player.z; }
    if (finite(msg.heading)) b.heading = msg.heading;
    b.riderId = null;
    player.bikeId = null;
    broadcast({ type: 'bike', ...publicBike(b) });
  }

  function onMessage(conn, msg) {
    if (msg.type === 'hello') return handleHello(conn, msg);
    const player = conn.player;
    if (!player) return; // 未 hello 的消息一律忽略
    switch (msg.type) {
      case 'move': handleMove(player, msg); break;
      case 'chop': handleChop(player, msg); break;
      case 'bike_mount': handleBikeMount(player, msg); break;
      case 'bike_dismount': handleBikeDismount(player, msg); break;
      case 'ping': conn.send({ type: 'pong', t: msg.t }); break;
    }
  }

  function onClose(conn) {
    conns.delete(conn);
    const player = conn.player;
    if (!player) return;
    if (player.bikeId) {
      const b = world.bikes.get(player.bikeId);
      if (b && b.riderId === player.id) {
        b.x = player.x; b.z = player.z; b.heading = player.heading; b.riderId = null;
        broadcast({ type: 'bike', ...publicBike(b) }, player.id);
      }
    }
    world.players.delete(player.id);
    dirtyMoves.delete(player.id);
    broadcast({ type: 'player_leave', id: player.id });
    log(`[maodou] ${player.id}「${player.name}」离开，在线 ${world.players.size}`);
  }

  const httpServer = http.createServer((req, res) => {
    res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
    res.end(`毛豆村联机服务端运行中，在线 ${world.players.size} 人。WebSocket 连接本端口即可。\n`);
  });
  httpServer.on('upgrade', (req, socket) => {
    const key = req.headers['sec-websocket-key'];
    if (!key) { socket.destroy(); return; }
    const accept = crypto.createHash('sha1').update(key + WS_GUID).digest('base64');
    socket.write(
      'HTTP/1.1 101 Switching Protocols\r\n' +
      'Upgrade: websocket\r\nConnection: Upgrade\r\n' +
      `Sec-WebSocket-Accept: ${accept}\r\n\r\n`);
    socket.setNoDelay(true);
    const conn = new WSConn(socket, msg => onMessage(conn, msg), () => onClose(conn));
    conns.add(conn);
  });

  // 位置广播节流 + 树重生 + 心跳
  const tick = setInterval(() => {
    if (dirtyMoves.size) {
      for (const m of dirtyMoves.values()) broadcast(m, m.id);
      dirtyMoves = new Map();
    }
    if (world.trees) {
      const now = Date.now();
      for (const t of world.trees.values()) {
        if (t.respawn_at && now >= t.respawn_at) {
          t.remaining = TREE_HP; t.respawn_at = null;
          broadcast({ type: 'resource', ...publicTree(t), felled: false, respawned: true });
        }
      }
    }
  }, MOVE_TICK_MS);
  const heartbeat = setInterval(() => {
    for (const conn of [...conns]) {
      if (!conn.alive) { conn.close(1001); continue; }
      conn.alive = false; conn.ping();
    }
  }, 25000);

  return {
    world,
    listen(port, host = '0.0.0.0') {
      return new Promise(resolve => httpServer.listen(port, host, () => resolve(httpServer.address())));
    },
    close() {
      clearInterval(tick); clearInterval(heartbeat);
      for (const conn of [...conns]) conn.close(1001);
      return new Promise(resolve => httpServer.close(() => resolve()));
    },
  };
}

if (import.meta.url === pathToFileURL(process.argv[1] || '').href) {
  const port = Number(process.env.PORT || 8765);
  const srv = createGameServer();
  srv.listen(port).then(addr => {
    console.log(`[maodou] 毛豆村联机服务端 ws://0.0.0.0:${addr.port}（零依赖，Ctrl+C 退出）`);
    console.log(`[maodou] 客户端联机：index.html?server=ws://<本机IP>:${addr.port}`);
  });
}
