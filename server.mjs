// 毛豆村 · 联机服务端（一期砍树/单车 + 二期钓鱼/挖矿 + 公交车 + 三期社交，零依赖，Node >= 18）
// 手写 RFC6455 WebSocket（握手/帧编解码/分片/ping-pong/close），不装任何包，
// 方便直接拷到云服务器 `node server.mjs` 运行。
//
// 权威范围：玩家加入/离开/位置广播、砍树结算（remaining/倒下/60s 重生/木材记账）、
// 钓鱼（抛竿/咬钩时机/渔获随机/鱼点余量）、挖矿（敲击/耗尽重生/矿石记账）、
// 共享单车占用与位置、公交车环线位置/停靠/乘客与车票扣木头（全程票 2 木头）。
// 客户端只发请求，状态以本进程内存为准（重启即重置）。
// 资源点统一模型 {id,type,x,z,remaining,respawn_at}：tree/fish/ore 同构。
//
// 树木清单来源：客户端树木是固定种子确定性生成的（同种子同 ID 同位置），
// 服务端不移植生成算法（依赖道路/民房数据，移植易漂移），改为首个联机客户端
// 在 hello 里上报资源点清单，服务端校验后采纳为权威清单；之后加入的客户端
// 只收到状态快照。若客户端版本不一致导致清单不同，以先到者为准（见 README 取舍）。
import http from 'node:http';
import crypto from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';

const WS_GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';
const BOUND = 990;                 // 核心区坐标钳制（米）
const CHOP_RANGE = 6;              // 砍树距离校验（客户端 3.4，放宽容忍延迟）
const MOUNT_RANGE = 6;             // 上车距离校验（客户端 3.2）
const CHOP_COOLDOWN_MS = 350;      // 每玩家砍树最小间隔
const TREE_HP = 3;
const TREE_RESPAWN_MS = 60000;
const FISH_RANGE = 8;              // 钓鱼距离校验（鱼点在河面边缘，岸边抛竿放宽）
const FISH_STOCK = 5;              // 每个钓鱼点渔获余量，钓空后重生
const FISH_RESPAWN_MS = 120000;
const FISH_BITE_MIN_MS = 1500;     // 抛竿后咬钩等待（服务端随机）
const FISH_BITE_MAX_MS = 6000;
const FISH_WINDOW_MS = 1500;       // 咬钩后收竿窗口，错过鱼跑掉
const CAST_COOLDOWN_MS = 800;
const MINE_RANGE = 6;
const MINE_COOLDOWN_MS = 350;
const ORE_RESPAWN_MS = 90000;
const ORE_HP = { stone: 3, iron: 4, copper: 4 };   // 敲击次数
// 浍河/黄河常见鱼种与权重（与客户端 FISH_SPECIES 一致，稀有度只影响权重与展示）
const FISH_SPECIES = [
  { id: 'crucian', weight: 30 }, { id: 'carp', weight: 25 },
  { id: 'grass', weight: 16 }, { id: 'silver', weight: 14 },
  { id: 'catfish', weight: 9 }, { id: 'yellowhead', weight: 4 },
  { id: 'mandarin', weight: 2 },
];
function rollFish() {
  const total = FISH_SPECIES.reduce((a, f) => a + f.weight, 0);
  let r = Math.random() * total;
  for (const f of FISH_SPECIES) { r -= f.weight; if (r <= 0) return f.id; }
  return 'crucian';
}
const sanitizeCounts = (obj, keys) => {
  const out = {};
  for (const k of keys)
    out[k] = obj && Number.isInteger(obj[k]) && obj[k] >= 0 && obj[k] <= 100000 ? obj[k] : 0;
  return out;
};

/* ================= 三期社交：账号/聊天/好友/组队 =================
   账号密码 scrypt 哈希存储（禁止明文、禁止回传/打日志）；会话 token 只存哈希；
   背包/位置/好友/队伍服务端权威并持久化到 JSON 文件（MAODOU_DATA）。
   访客保留：不带 token 的 hello 照旧进村，但背包不云存、不能好友/组队/私聊。 */
const TOKEN_TTL_MS = 7 * 24 * 3600 * 1000;      // 会话 token 7 天过期
const AUTH_MAX_FAILS = 8;                        // 同 IP 10 分钟内登录/注册失败上限
const AUTH_FAIL_WINDOW_MS = 10 * 60 * 1000;
const CHAT_MAX_LEN = 200;
const CHAT_BURST = 4;                            // 聊天令牌桶：突发 4 条
const CHAT_REFILL_MS = 1500;                     // 每 1.5 秒回 1 个令牌，防刷屏
const TEAM_MAX = 6;
const INVITE_TTL_MS = 120000;
// 基础敏感词表（可扩展：环境变量 MAODOU_BADWORDS 逗号分隔追加）；命中替换 ***，服务端为准
const BADWORDS = ['傻逼','煞笔','操你','草泥马','妈的','他妈','去死','贱人','婊子','混蛋',
  '赌博','博彩','裸聊','色情','代开发票','刷单','fuck','shit','bitch','porn','casino',
  ...(process.env.MAODOU_BADWORDS || '').split(',').map(w => w.trim()).filter(Boolean)];
function filterChat(text) {
  let out = text;
  for (const w of BADWORDS) {
    if (!w) continue;
    out = out.split(w).join('***');
    const lw = w.toLowerCase();
    if (lw !== w) { // 英文词不分大小写
      let i = out.toLowerCase().indexOf(lw);
      while (i >= 0) { out = out.slice(0, i) + '***' + out.slice(i + lw.length);
        i = out.toLowerCase().indexOf(lw, i + 3); }
    }
  }
  return out;
}
const USERNAME_RE = /^[\w\u4e00-\u9fff-]{3,16}$/u;
const sha256hex = v => crypto.createHash('sha256').update(v).digest('hex');
function scryptHash(password) {
  return new Promise((resolve, reject) => {
    const salt = crypto.randomBytes(16).toString('hex');
    crypto.scrypt(password, salt, 64, (err, key) =>
      err ? reject(err) : resolve({ salt, hash: key.toString('hex') }));
  });
}
function scryptVerify(password, salt, expectedHex) {
  return new Promise(resolve => {
    crypto.scrypt(password, salt, 64, (err, key) => {
      if (err) return resolve(false);
      const exp = Buffer.from(expectedHex, 'hex');
      resolve(exp.length === key.length && crypto.timingSafeEqual(exp, key));
    });
  });
}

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

/* ================= 公交车（环线，服务端权威） =================
   站点落在真实道路旁：乔村→乔村北社区→新田路口→工业区→侯后线→浍河边→回乔村。
   路线途经点沿真实道路骨架（村道/侯后线/新田路等 OSM 折线）取点，
   工业区与浍河边为支线折返（到站停靠后原路返回主线）。
   车票：上车消耗 2 木头、全程票价（坐任意站下车不再扣，下车再上重新买票）。 */
const BUS_FARE_WOOD = 2;           // 全程票价：2 木头
const BUS_COUNT = 2;               // 2 辆车错开半圈（可扩展：改数量即增减班次）
const BUS_BOARD_RANGE = 9;         // 上车距离校验（客户端 7，放宽容忍延迟）
const BUS_STOPS = [ // [id, 站名key, x, z]（站名四语在客户端 I18N）
  ['busstop-1', 'qiaocun', 16, -15],
  ['busstop-2', 'qiaocunbei', -191, -501],
  ['busstop-3', 'xintian', -728, -950],
  ['busstop-4', 'gongye', 648, -274],
  ['busstop-5', 'houhou', 249, 486],
  ['busstop-6', 'huihe', 448, 546],
];
// 路线途经点 [x,z,停靠站序号?]，首尾相连成环
const BUS_ROUTE = [
  [16, -15, 0], [39, -120], [40, -138], [-208, -133], [-201, -245], [-191, -501, 1],
  [-433, -501], [-448, -577], [-477, -704], [-555, -745], [-592, -917], [-620, -969],
  [-728, -950, 2], [-620, -965], [-128, -966], [86, -960], [376, -958], [385, -582],
  [390, -274], [648, -274, 3], [390, -274], [395, -159], [258, 450], [249, 486, 4],
  [448, 546, 5], [249, 486], [205, 454], [-213, 396], [-224, 133], [-217, 13], [3, 3],
];
// 预计算时间线：每段 either 停靠(dwell) or 行驶(drive)，位置是时间的确定性函数，
// 服务端与客户端用同一套数学，客户端凭 welcome 的 serverTime/busEpoch 本地推算，
// 服务端只广播到站/发车事件与乘客变化（另 2Hz 快照校准）。
function buildBusTimeline(speed, dwellMs) {
  const entries = [];
  const n = BUS_ROUTE.length;
  for (let i = 0; i < n; i++) {
    const [x, z, stop] = BUS_ROUTE[i];
    const [nx, nz] = BUS_ROUTE[(i + 1) % n];
    const [px, pz] = BUS_ROUTE[(i - 1 + n) % n];
    const headingOut = Math.atan2(nx - x, nz - z);
    if (stop !== undefined) entries.push({
      kind: 'dwell', stopIndex: stop, x, z, dur: dwellMs,
      headingIn: Math.atan2(x - px, z - pz), headingOut,
    });
    const dist = Math.hypot(nx - x, nz - z);
    // 下一停靠站（报站用）
    let nextStop = null;
    for (let k = 1; k <= n; k++) {
      const st = BUS_ROUTE[(i + k) % n][2];
      if (st !== undefined) { nextStop = st; break; }
    }
    entries.push({ kind: 'drive', x, z, nx, nz, dist, dur: dist / speed * 1000,
                   heading: headingOut, nextStopIndex: nextStop });
  }
  const cycleMs = entries.reduce((a, e) => a + e.dur, 0);
  return { entries, cycleMs };
}
const lerpAngle = (a, b, t) => {
  let d = b - a;
  while (d > Math.PI) d -= Math.PI * 2;
  while (d < -Math.PI) d += Math.PI * 2;
  return a + d * t;
};
// bus: {id, offsetMs}；返回 {x,z,heading,state,stopIndex,nextStopIndex,etaNextMs}
function busStateAt(timeline, bus, nowMs, epochMs) {
  let t = (nowMs - epochMs + bus.offsetMs) % timeline.cycleMs;
  if (t < 0) t += timeline.cycleMs;
  for (const e of timeline.entries) {
    if (t < e.dur) {
      if (e.kind === 'dwell') {
        // 停靠期间车头从进站方向缓转到出站方向（支线折返站掉头不瞬移）
        const k = Math.min(1, t / Math.min(e.dur, 2500));
        return { x: e.x, z: e.z, heading: lerpAngle(e.headingIn, e.headingOut, k),
                 state: 'dwell', stopIndex: e.stopIndex, nextStopIndex: null,
                 dwellLeftMs: Math.round(e.dur - t) };
      }
      const k = e.dist ? (t / 1000 * (e.dist / (e.dur / 1000))) / e.dist : 0;
      return { x: e.x + (e.nx - e.x) * k, z: e.z + (e.nz - e.z) * k,
               heading: e.heading, state: 'driving', stopIndex: null,
               nextStopIndex: e.nextStopIndex, etaNextMs: Math.round(e.dur - t) };
    }
    t -= e.dur;
  }
  const e = timeline.entries[0];
  return { x: e.x, z: e.z, heading: e.headingOut || 0, state: 'dwell',
           stopIndex: e.stopIndex ?? null, nextStopIndex: null, dwellLeftMs: 0 };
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
    resources: null,      // Map id -> {id,type,kind,x,z,remaining,maxRemaining,respawn_at}
    adoptedTypes: new Set(), // 已采纳的资源类型（旧客户端先连只有 tree，新客户端可补采 fish/ore）
    bikes: initialBikes(),
    buses: [],            // [{id, offsetMs, prevState, prevStop}]，位置由时间线推算
    busEpoch: Date.now(),
    nextPlayerSeq: 1,
    accounts: new Map(),  // usernameLower -> account（持久化）
    teams: new Map(),     // teamId -> {id,leader,members:[usernameLower]}（持久化）
    reports: [],          // 举报记录（持久化，管理员处理）
    teamInvites: new Map(), // usernameLower -> {teamId,from,exp}（内存）
    nextAccountSeq: 1,
    nextTeamSeq: 1,
  };
}

function publicPlayer(p) {
  return { id: p.id, name: p.name, username: p.username || null,
           x: p.x, z: p.z, heading: p.heading,
           bikeId: p.bikeId, busId: p.busId || null, teamId: p.teamId || null };
}
function publicResource(r) {
  return { id: r.id, type: r.type, resource_type: r.type, kind: r.kind || null, remaining: r.remaining,
           respawn_at: r.respawn_at, state: r.respawn_at ? 'gone' : 'alive' };
}
const publicTree = publicResource; // 一期字段兼容
function publicInventory(p) {
  return { wood: p.wood, fish: { ...p.fish }, ores: { ...p.ores } };
}
function publicBike(b) {
  return { id: b.id, x: b.x, z: b.z, heading: b.heading, riderId: b.riderId };
}

export function createGameServer({ log = console.log, busSpeed = 13, busDwellMs = 7000,
  dataFile = process.env.MAODOU_DATA ||
    path.join(path.dirname(fileURLToPath(import.meta.url)), 'maodou-data.json'),
  adminToken = process.env.MAODOU_ADMIN_TOKEN || '',
  tokenTtlMs = TOKEN_TTL_MS } = {}) {
  const world = createWorld();
  const busTimeline = buildBusTimeline(busSpeed, busDwellMs);
  for (let i = 0; i < BUS_COUNT; i++)
    world.buses.push({ id: 'bus-' + (i + 1),
      offsetMs: Math.floor(busTimeline.cycleMs * i / BUS_COUNT),
      prevState: null, prevStop: null });
  const busNow = (bus, now = Date.now()) => busStateAt(busTimeline, bus, now, world.busEpoch);
  const busPassengers = busId =>
    [...world.players.values()].filter(p => p.busId === busId).map(p => p.id);
  const publicBus = (bus, now = Date.now()) => {
    const st = busNow(bus, now);
    return { id: bus.id, x: Math.round(st.x * 10) / 10, z: Math.round(st.z * 10) / 10,
      heading: Math.round(st.heading * 1000) / 1000, state: st.state,
      stopIndex: st.stopIndex, nextStopIndex: st.nextStopIndex,
      dwellLeftMs: st.dwellLeftMs || 0, etaNextMs: st.etaNextMs || 0,
      passengers: busPassengers(bus.id) };
  };
  const busSnapshot = () => ({ type: 'bus', serverTime: Date.now(),
    busEpoch: world.busEpoch, fareWood: BUS_FARE_WOOD,
    buses: world.buses.map(b => publicBus(b)) });
  const conns = new Set();
  let dirtyMoves = new Map(); // playerId -> 最新位置，tick 时合并广播

  /* ---- 三期持久化：账号/队伍/举报落 JSON（原子写 tmp+rename，防抖） ---- */
  let saveTimer = null, saveWarned = false;
  function loadData() {
    try {
      const raw = fs.readFileSync(dataFile, 'utf8');
      if (!raw.trim()) return; // 部署脚本预建的空文件
      const d = JSON.parse(raw);
      for (const a of Object.values(d.accounts || {})) {
        a.sessions = (a.sessions || []).filter(s2 => s2.exp > Date.now());
        world.accounts.set(a.username.toLowerCase(), a);
        const n = parseInt(String(a.id).replace(/\D/g, ''), 10);
        if (n >= world.nextAccountSeq) world.nextAccountSeq = n + 1;
      }
      for (const t of Object.values(d.teams || {})) {
        world.teams.set(t.id, t);
        const n = parseInt(String(t.id).replace(/\D/g, ''), 10);
        if (n >= world.nextTeamSeq) world.nextTeamSeq = n + 1;
      }
      world.reports = Array.isArray(d.reports) ? d.reports.slice(-500) : [];
      log(`[maodou] 已载入账号数据 ${world.accounts.size} 个账号（${dataFile}）`);
    } catch (e) {
      if (e.code !== 'ENOENT') log(`[maodou] 账号数据载入失败（${e.message}），以空数据启动`);
    }
  }
  function saveDataNow() {
    try {
      const data = { v: 1,
        accounts: Object.fromEntries(world.accounts),
        teams: Object.fromEntries(world.teams),
        reports: world.reports.slice(-500) };
      const tmp = dataFile + '.tmp';
      fs.writeFileSync(tmp, JSON.stringify(data), { mode: 0o600 });
      fs.renameSync(tmp, dataFile);
    } catch (e) {
      if (!saveWarned) { saveWarned = true;
        log(`[maodou] 警告：账号数据无法写入 ${dataFile}（${e.message}）。` +
            '请检查目录权限（systemd User=nobody 需可写，见 server/README.md），本次运行账号仅存内存。'); }
    }
  }
  function saveData() { // 防抖 800ms，避免每次记账都写盘
    if (saveTimer) return;
    saveTimer = setTimeout(() => { saveTimer = null; saveDataNow(); }, 800);
    if (saveTimer.unref) saveTimer.unref();
  }
  loadData();
  const onlineByUsername = new Map(); // usernameLower -> player
  const authFails = new Map();        // ip -> [失败时间戳]
  function authRateLimited(ip) {
    const now = Date.now();
    const arr = (authFails.get(ip) || []).filter(t => now - t < AUTH_FAIL_WINDOW_MS);
    authFails.set(ip, arr);
    return arr.length >= AUTH_MAX_FAILS;
  }
  function authFailed(ip) {
    const arr = authFails.get(ip) || []; arr.push(Date.now()); authFails.set(ip, arr);
  }
  function accountOf(player) {
    return player && player.usernameLower ? world.accounts.get(player.usernameLower) : null;
  }
  // 把在线账号玩家的背包/位置同步回账号并落盘（服务端权威记账的持久化出口）
  function persistPlayer(player) {
    const a = accountOf(player); if (!a) return;
    a.inventory = publicInventory(player);
    a.position = { x: Math.round(player.x * 10) / 10, z: Math.round(player.z * 10) / 10,
                   heading: player.heading };
    a.lastSeenAt = Date.now();
    saveData();
  }
  function friendStateFor(a) {
    const brief = un => {
      const acc = world.accounts.get(un);
      const on = onlineByUsername.get(un);
      return { username: acc ? acc.username : un,
        displayName: acc ? acc.displayName : un, online: !!on,
        x: on ? Math.round(on.x) : null, z: on ? Math.round(on.z) : null };
    };
    return { type: 'friend_state',
      friends: (a.friends || []).map(brief),
      requestsIn: (a.friendRequestsIn || []).map(brief) };
  }
  function pushFriendState(usernameLower) {
    const a = world.accounts.get(usernameLower);
    const on = onlineByUsername.get(usernameLower);
    if (a && on) on.conn.send(friendStateFor(a));
  }
  function teamStateFor(team) {
    if (!team) return { type: 'team_state', team: null };
    return { type: 'team_state', team: { id: team.id, leader: team.leader,
      members: team.members.map(un => {
        const acc = world.accounts.get(un);
        const on = onlineByUsername.get(un);
        return { username: acc ? acc.username : un,
          displayName: acc ? acc.displayName : un, online: !!on,
          x: on ? Math.round(on.x) : null, z: on ? Math.round(on.z) : null };
      }) } };
  }
  function pushTeamState(team) {
    if (!team) return;
    const msg = teamStateFor(team);
    for (const un of team.members) {
      const on = onlineByUsername.get(un);
      if (on) on.conn.send(msg);
    }
  }
  function socialSnapshot(player) {
    const a = accountOf(player);
    if (!a) return { account: null, friends: [], requestsIn: [], team: null };
    const fs2 = friendStateFor(a);
    const team = a.teamId ? world.teams.get(a.teamId) : null;
    return { account: { id: a.id, username: a.username, displayName: a.displayName },
      friends: fs2.friends, requestsIn: fs2.requestsIn,
      team: team ? teamStateFor(team).team : null };
  }

  function broadcast(obj, exceptId = null) {
    for (const p of world.players.values())
      if (p.id !== exceptId) p.conn.send(obj);
  }

  // 资源清单采纳：按类型分组，先到者为准；某类型尚未采纳时后续客户端可补采
  // （一期旧客户端只上报 tree，二期客户端补 fish/ore，不用重启服务端）。
  // 返回本次是否采纳了 tree（welcome.treeManifestAdopted 一期语义不变）。
  function adoptManifest(list) {
    if (!Array.isArray(list) || list.length < 1 || list.length > 2000) return false;
    const byType = { tree: [], fish: [], ore: [] };
    for (const r of list) {
      if (!r || typeof r.id !== 'string') return false;
      const type = r.type || 'tree'; // 一期旧客户端不上报 type
      if (!byType[type] || !new RegExp('^' + type + '-\\d{1,6}$').test(r.id)) return false;
      if (!finite(r.x) || !finite(r.z) || Math.abs(r.x) > 1000 || Math.abs(r.z) > 1000) return false;
      if (type === 'ore' && !ORE_HP[r.kind]) return false;
      byType[type].push(r);
    }
    if (!world.resources) world.resources = new Map();
    let adoptedTree = false;
    for (const type of Object.keys(byType)) {
      if (!byType[type].length || world.adoptedTypes.has(type)) continue;
      const seen = new Set();
      for (const r of byType[type]) {
        if (seen.has(r.id) || world.resources.has(r.id)) return adoptedTree;
        seen.add(r.id);
      }
      for (const r of byType[type]) {
        const max = type === 'tree' ? TREE_HP : type === 'fish' ? FISH_STOCK : ORE_HP[r.kind];
        world.resources.set(r.id, { id: r.id, type, kind: r.kind || null, x: r.x, z: r.z,
          remaining: max, maxRemaining: max, respawn_at: null });
      }
      world.adoptedTypes.add(type);
      if (type === 'tree') adoptedTree = true;
      log(`[maodou] 采纳资源清单 ${type} × ${byType[type].length}（联机客户端上报）`);
    }
    return adoptedTree;
  }


  /* ---- 三期：注册/登录/token（密码只进 scrypt，永不回传/打日志） ---- */
  function issueToken(a) {
    const token = crypto.randomBytes(32).toString('hex');
    a.sessions = (a.sessions || []).filter(s2 => s2.exp > Date.now());
    a.sessions.push({ hash: sha256hex(token), exp: Date.now() + tokenTtlMs });
    saveData();
    return { token, expiresAt: Date.now() + tokenTtlMs };
  }
  function accountByToken(token) {
    if (typeof token !== 'string' || token.length < 32) return null;
    const h = sha256hex(token);
    for (const a of world.accounts.values()) {
      a.sessions = (a.sessions || []).filter(s2 => s2.exp > Date.now());
      if (a.sessions.some(s2 => s2.hash === h)) return a;
    }
    return null;
  }
  function authOk(conn, a, extra = {}) {
    conn.send({ type: 'auth_ok', ...issueToken(a),
      account: { id: a.id, username: a.username, displayName: a.displayName,
        inventory: a.inventory, position: a.position }, ...extra });
  }
  async function handleAuth(conn, msg) {
    const ip = conn.remoteAddress || 'unknown';
    const fail = reason => { authFailed(ip); conn.send({ type: 'auth_error', reason }); };
    if (conn.player) return conn.send({ type: 'auth_error', reason: 'already_in_game' });
    if (authRateLimited(ip)) return conn.send({ type: 'auth_error', reason: 'rate_limited' });
    if (msg.type === 'auth_token') {
      const a = accountByToken(msg.token);
      if (!a) return fail('bad_token');
      if (a.bannedUntil && a.bannedUntil > Date.now())
        return conn.send({ type: 'auth_error', reason: 'banned', bannedUntil: a.bannedUntil });
      conn.pendingAccount = a;
      return authOk(conn, a, { viaToken: true });
    }
    const username = String(msg.username || '').trim();
    const password = String(msg.password || '');
    if (!USERNAME_RE.test(username)) return fail('bad_username');
    if (password.length < 6 || password.length > 64) return fail('bad_password');
    const un = username.toLowerCase();
    if (msg.type === 'auth_register') {
      if (world.accounts.has(un)) return fail('username_taken');
      const { salt, hash } = await scryptHash(password);
      if (world.accounts.has(un)) return fail('username_taken'); // 并发注册竞态
      const a = { id: 'u' + (world.nextAccountSeq++), username,
        displayName: String(msg.displayName || username).slice(0, 12) || username,
        salt, hash, createdAt: Date.now(), lastSeenAt: Date.now(),
        inventory: { wood: 0, fish: sanitizeCounts(null, FISH_SPECIES.map(f => f.id)),
                     ores: sanitizeCounts(null, Object.keys(ORE_HP)) },
        position: { x: 0, z: 0, heading: Math.PI },
        friends: [], friendRequestsIn: [], teamId: null, sessions: [], bannedUntil: 0 };
      world.accounts.set(un, a);
      saveDataNow();
      conn.pendingAccount = a;
      log(`[maodou] 新账号注册 ${a.id}「${username}」`);
      return authOk(conn, a, { registered: true });
    }
    // auth_login
    const a = world.accounts.get(un);
    if (!a) { await scryptVerify(password, '0'.repeat(32), '0'.repeat(128)); return fail('bad_credentials'); }
    if (!(await scryptVerify(password, a.salt, a.hash))) return fail('bad_credentials');
    if (a.bannedUntil && a.bannedUntil > Date.now())
      return conn.send({ type: 'auth_error', reason: 'banned', bannedUntil: a.bannedUntil });
    conn.pendingAccount = a;
    return authOk(conn, a);
  }

  function handleHello(conn, msg) {
    if (conn.player) return; // 重复 hello 忽略
    // 三期：带有效 token（或刚 auth 成功）= 账号玩家，背包/位置以服务端账号为准，
    // 忽略客户端上报的 wood/fish/ores（防伪造）；无 token = 访客，照旧采纳本地值。
    const account = accountByToken(msg.token) || conn.pendingAccount || null;
    if (account && onlineByUsername.has(account.username.toLowerCase())) {
      conn.send({ type: 'auth_error', reason: 'already_online' });
      conn.close(4001); return; // 同账号只许一处在线，防双开刷物资
    }
    const name = account ? account.displayName
      : (String(msg.name || '村民').slice(0, 12) || '村民');
    const inv0 = account ? account.inventory : null;
    const pos0 = account && account.position ? account.position : null;
    const player = {
      id: account ? account.id : 'p' + (world.nextPlayerSeq++), // 账号 player_id 稳定
      name,
      username: account ? account.username : null,
      usernameLower: account ? account.username.toLowerCase() : null,
      teamId: account ? (account.teamId || null) : null,
      x: pos0 && finite(pos0.x) ? clamp(pos0.x, -BOUND, BOUND)
         : finite(msg.x) ? clamp(msg.x, -BOUND, BOUND) : 0,
      z: pos0 && finite(pos0.z) ? clamp(pos0.z, -BOUND, BOUND)
         : finite(msg.z) ? clamp(msg.z, -BOUND, BOUND) : 0,
      heading: pos0 && finite(pos0.heading) ? pos0.heading
         : finite(msg.heading) ? msg.heading : Math.PI,
      bikeId: null,
      busId: null,
      wood: inv0 ? (inv0.wood | 0)
        : Number.isInteger(msg.wood) && msg.wood >= 0 && msg.wood <= 100000 ? msg.wood : 0,
      fish: sanitizeCounts(inv0 ? inv0.fish : msg.fish, FISH_SPECIES.map(f => f.id)),
      ores: sanitizeCounts(inv0 ? inv0.ores : msg.ores, Object.keys(ORE_HP)),
      chatTokens: CHAT_BURST, chatRefillAt: Date.now(),
      fishing: null,      // {spotId, biteAt, windowEnd}
      lastChopAt: 0,
      lastMineAt: 0,
      lastCastAt: 0,
      lastMoveAt: Date.now(),
      conn,
    };
    conn.player = player;
    world.players.set(player.id, player);
    if (player.usernameLower) onlineByUsername.set(player.usernameLower, player);
    const adopted = adoptManifest(msg.resources);
    const all = world.resources ? [...world.resources.values()] : [];
    conn.send({
      type: 'welcome', playerId: player.id, serverTime: Date.now(), wood: player.wood,
      inventory: publicInventory(player),
      treeManifestAdopted: adopted,
      players: [...world.players.values()].filter(p => p.id !== player.id).map(publicPlayer),
      trees: all.filter(r => r.type === 'tree').map(publicResource), // 一期兼容
      resources: all.map(publicResource),
      bikes: [...world.bikes.values()].map(publicBike),
      // 公交：旧客户端忽略未知字段；新客户端凭 busEpoch+serverTime 本地推算位置
      busEpoch: world.busEpoch, fareWood: BUS_FARE_WOOD,
      busStops: BUS_STOPS.map(([id, key, x, z]) => ({ id, key, x, z })),
      buses: world.buses.map(b => publicBus(b)),
      // 三期社交快照（旧客户端忽略）：账号/好友/队伍；访客 account=null
      social: socialSnapshot(player),
      x: player.x, z: player.z, heading: player.heading, // 账号玩家以服务端位置为准
    });
    if (account) { // 通知好友/队友我上线了
      for (const un of account.friends || []) pushFriendState(un);
      if (player.teamId) pushTeamState(world.teams.get(player.teamId));
    }
    broadcast({ type: 'player_join', player: publicPlayer(player) }, player.id);
    log(`[maodou] ${player.id}「${name}」加入，在线 ${world.players.size}`);
  }

  function handleMove(player, msg) {
    if (player.busId) { // 在公交上：位置以服务端公交为准，客户端上报只当心跳
      if (finite(msg.heading)) player.heading = msg.heading;
      player.lastMoveAt = Date.now();
      return;
    }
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
    if (player.fishing && world.resources) {
      const spot = world.resources.get(player.fishing.spotId);
      if (!spot || Math.hypot(player.x - spot.x, player.z - spot.z) > FISH_RANGE + 3)
        player.fishing = null; // 走远了，竿自动收回
    }
    if (finite(msg.heading)) player.heading = msg.heading;
    player.lastMoveAt = now;
    if (player.bikeId) {
      const b = world.bikes.get(player.bikeId);
      if (b) { b.x = nx; b.z = nz; b.heading = player.heading; }
    }
    dirtyMoves.set(player.id, {
      type: 'player_move', id: player.id, x: player.x, z: player.z,
      heading: player.heading, bikeId: player.bikeId, busId: player.busId || null,
    });
  }

  function handleChop(player, msg) {
    const reject = (reason, t) => player.conn.send({
      ...(t ? publicResource(t) : {}),
      type: 'chop_rejected', resource_id: msg.resource_id, reason,
    });
    if (!world.resources) return reject('no_trees');
    const t = world.resources.get(msg.resource_id);
    if (!t || t.type !== 'tree') return reject('unknown_tree');
    if (player.busId) return reject('on_bus', t);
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
      player.conn.send({ type: 'inventory', ...publicInventory(player) });
    }
    broadcast({ ...publicResource(t), type: 'resource', by: player.id, felled });
  }

  /* ---- 二期：钓鱼（抛竿→服务端定咬钩时机→窗口内收竿→服务端随机渔获） ---- */
  function handleFishCast(player, msg) {
    const reject = (reason, r) => player.conn.send({
      ...(r ? publicResource(r) : {}),
      type: 'fish_rejected', resource_id: msg.resource_id, reason,
    });
    if (!world.resources) return reject('no_spots');
    const spot = world.resources.get(msg.resource_id);
    if (!spot || spot.type !== 'fish') return reject('unknown_spot');
    if (player.busId) return reject('on_bus', spot);
    const now = Date.now();
    if (player.fishing) return reject('already_fishing', spot);
    if (now - player.lastCastAt < CAST_COOLDOWN_MS) return reject('cooldown', spot);
    if (spot.respawn_at || spot.remaining <= 0) return reject('spot_empty', spot);
    if (Math.hypot(player.x - spot.x, player.z - spot.z) > FISH_RANGE) return reject('too_far', spot);
    player.lastCastAt = now;
    const biteIn = FISH_BITE_MIN_MS + Math.random() * (FISH_BITE_MAX_MS - FISH_BITE_MIN_MS);
    player.fishing = { spotId: spot.id, biteAt: now + biteIn, windowEnd: now + biteIn + FISH_WINDOW_MS, biteSent: false };
    player.conn.send({ type: 'fish_cast_ok', resource_id: spot.id });
    broadcast({ type: 'fish_state', id: spot.id, by: player.id, state: 'cast' }, player.id);
  }

  function handleFishReel(player) {
    const f = player.fishing;
    if (!f) return player.conn.send({ type: 'fish_rejected', reason: 'not_fishing' });
    player.fishing = null;
    const now = Date.now();
    const spot = world.resources ? world.resources.get(f.spotId) : null;
    if (now < f.biteAt) { // 提早收竿，鱼没咬钩
      player.conn.send({ type: 'fish_result', caught: false, reason: 'too_early', resource_id: f.spotId });
      broadcast({ type: 'fish_state', id: f.spotId, by: player.id, state: 'escaped' }, player.id);
      return;
    }
    if (now > f.windowEnd || !spot || spot.remaining <= 0) { // 错过窗口/鱼点被钓空
      player.conn.send({ type: 'fish_result', caught: false, reason: 'too_late', resource_id: f.spotId });
      broadcast({ type: 'fish_state', id: f.spotId, by: player.id, state: 'escaped' }, player.id);
      return;
    }
    const species = rollFish();
    spot.remaining -= 1;
    if (spot.remaining <= 0) { spot.remaining = 0; spot.respawn_at = now + FISH_RESPAWN_MS; }
    player.fish[species] += 1;
    player.conn.send({ type: 'fish_result', caught: true, species, resource_id: spot.id });
    player.conn.send({ type: 'inventory', ...publicInventory(player) });
    broadcast({ ...publicResource(spot), type: 'resource', by: player.id, caught: species });
  }

  /* ---- 二期：挖矿（敲击扣 remaining，耗尽出矿 1~2 并定时重生） ---- */
  function handleMine(player, msg) {
    const reject = (reason, r) => player.conn.send({
      ...(r ? publicResource(r) : {}),
      type: 'mine_rejected', resource_id: msg.resource_id, reason,
    });
    if (!world.resources) return reject('no_ores');
    const r = world.resources.get(msg.resource_id);
    if (!r || r.type !== 'ore') return reject('unknown_ore');
    if (player.busId) return reject('on_bus', r);
    const now = Date.now();
    if (now - player.lastMineAt < MINE_COOLDOWN_MS) return reject('cooldown', r);
    if (r.respawn_at || r.remaining <= 0) return reject('ore_gone', r);
    if (Math.hypot(player.x - r.x, player.z - r.z) > MINE_RANGE) return reject('too_far', r);
    player.lastMineAt = now;
    r.remaining -= 1;
    let mined = null;
    if (r.remaining <= 0) {
      r.remaining = 0;
      r.respawn_at = now + ORE_RESPAWN_MS;
      mined = { kind: r.kind, count: 1 + (Math.random() < 0.35 ? 1 : 0) };
      player.ores[r.kind] += mined.count;
      player.conn.send({ type: 'inventory', ...publicInventory(player) });
    }
    broadcast({ ...publicResource(r), type: 'resource', by: player.id, mined });
  }

  function handleBikeMount(player, msg) {
    const b = world.bikes.get(msg.bike_id);
    const reject = reason => player.conn.send({ type: 'bike_rejected', bike_id: msg.bike_id, reason });
    if (!b) return reject('unknown_bike');
    if (player.busId) return reject('on_bus');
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

  /* ---- 公交车：上车扣 2 木头全程票，服务端记账；到站停靠才可上下车 ---- */
  function handleBusBoard(player, msg) {
    const reject = reason => player.conn.send({ type: 'bus_rejected', bus_id: msg.bus_id, reason });
    const bus = world.buses.find(b => b.id === msg.bus_id);
    if (!bus) return reject('unknown_bus');
    if (player.busId) return reject('already_on_bus');
    if (player.bikeId) return reject('riding_bike');
    const st = busNow(bus);
    if (st.state !== 'dwell') return reject('not_dwelling');
    if (Math.hypot(player.x - st.x, player.z - st.z) > BUS_BOARD_RANGE) return reject('too_far');
    if (player.wood < BUS_FARE_WOOD) return reject('no_wood'); // 木头不足不能上车
    player.wood -= BUS_FARE_WOOD; // 全程票价，上车扣一次
    player.busId = bus.id;
    player.fishing = null;
    player.x = st.x; player.z = st.z; player.heading = st.heading;
    player.lastMoveAt = Date.now();
    player.conn.send({ type: 'inventory', ...publicInventory(player) });
    broadcast({ type: 'bus_passenger', bus_id: bus.id, playerId: player.id,
      action: 'board', stopIndex: st.stopIndex, fareWood: BUS_FARE_WOOD,
      passengers: busPassengers(bus.id) });
    broadcast(busSnapshot());
    log(`[maodou] ${player.id}「${player.name}」在 ${BUS_STOPS[st.stopIndex][1]} 站上 ${bus.id}，扣 ${BUS_FARE_WOOD} 木头`);
  }

  function handleBusAlight(player) {
    const reject = (reason, extra = {}) =>
      player.conn.send({ type: 'bus_rejected', bus_id: player.busId, reason, ...extra });
    if (!player.busId) return reject('not_on_bus');
    const bus = world.buses.find(b => b.id === player.busId);
    const st = busNow(bus);
    if (st.state !== 'dwell') // 行驶中不能下，提示下一站
      return reject('driving', { nextStopIndex: st.nextStopIndex });
    // 下车落在车门侧（车身右侧 3.2 米）
    player.x = clamp(st.x + Math.cos(st.heading) * 3.2, -BOUND, BOUND);
    player.z = clamp(st.z - Math.sin(st.heading) * 3.2, -BOUND, BOUND);
    player.heading = st.heading;
    player.lastMoveAt = Date.now();
    const stopIndex = st.stopIndex;
    player.busId = null;
    broadcast({ type: 'bus_passenger', bus_id: bus.id, playerId: player.id,
      action: 'alight', stopIndex, x: player.x, z: player.z,
      passengers: busPassengers(bus.id) });
    broadcast(busSnapshot());
    log(`[maodou] ${player.id}「${player.name}」在 ${BUS_STOPS[stopIndex][1]} 站下车`);
  }


  /* ---- 三期：世界聊天（world/team/friend 私聊，服务端过滤+限速） ---- */
  function handleChat(player, msg) {
    const reject = reason => player.conn.send({ type: 'chat_rejected', reason });
    const a = accountOf(player);
    if (a && a.bannedUntil && a.bannedUntil > Date.now()) return reject('banned');
    const channel = ['world', 'team', 'friend'].includes(msg.channel) ? msg.channel : 'world';
    let text = String(msg.text || '').replace(/\s+/g, ' ').trim().slice(0, CHAT_MAX_LEN);
    if (!text) return reject('empty');
    // 令牌桶限速防刷屏
    const now = Date.now();
    const refill = Math.floor((now - player.chatRefillAt) / CHAT_REFILL_MS);
    if (refill > 0) { player.chatTokens = Math.min(CHAT_BURST, player.chatTokens + refill);
      player.chatRefillAt += refill * CHAT_REFILL_MS; }
    if (player.chatTokens < 1) return reject('too_fast');
    player.chatTokens -= 1;
    text = filterChat(text); // 敏感词服务端过滤为准
    const out = { type: 'chat_msg', channel, text, ts: now,
      from: { id: player.id, name: player.name, username: player.username } };
    if (channel === 'world') { broadcast(out); return; }
    if (!a) return reject('need_account');
    if (channel === 'team') {
      const team = player.teamId ? world.teams.get(player.teamId) : null;
      if (!team) return reject('no_team');
      out.teamId = team.id;
      for (const un of team.members) {
        const on = onlineByUsername.get(un); if (on) on.conn.send(out);
      }
      return;
    }
    // friend 私聊：只能发给好友，对方在线才送达（离线留言后续期）
    const toUn = String(msg.to || '').toLowerCase();
    if (!(a.friends || []).includes(toUn)) return reject('not_friend');
    const target = onlineByUsername.get(toUn);
    if (!target) return reject('offline');
    out.to = target.username;
    target.conn.send(out);
    player.conn.send(out); // 回显给发送者
  }

  /* ---- 三期：好友（搜索/请求/同意拒绝/列表在线状态） ---- */
  function handleFriend(player, msg) {
    const reject = reason => player.conn.send({ type: 'friend_rejected', reason });
    const a = accountOf(player);
    if (!a) return reject('need_account');
    const me = player.usernameLower;
    if (msg.type === 'friend_search') {
      const q = String(msg.query || '').trim().toLowerCase().slice(0, 16);
      const results = [];
      if (q) for (const [un, acc] of world.accounts) {
        if (un === me) continue;
        if (un.includes(q) || acc.displayName.toLowerCase().includes(q))
          results.push({ username: acc.username, displayName: acc.displayName,
            online: onlineByUsername.has(un),
            isFriend: (a.friends || []).includes(un) });
        if (results.length >= 10) break;
      }
      return player.conn.send({ type: 'friend_search_result', results });
    }
    if (msg.type === 'friend_list') return player.conn.send(friendStateFor(a));
    const toUn = String(msg.username || '').toLowerCase();
    const target = world.accounts.get(toUn);
    if (msg.type === 'friend_request') {
      if (!target || toUn === me) return reject('no_such_user');
      if ((a.friends || []).includes(toUn)) return reject('already_friend');
      target.friendRequestsIn = target.friendRequestsIn || [];
      if (!target.friendRequestsIn.includes(me)) target.friendRequestsIn.push(me);
      saveData();
      pushFriendState(toUn);
      return player.conn.send({ type: 'friend_request_sent', username: target.username });
    }
    if (msg.type === 'friend_respond') {
      a.friendRequestsIn = (a.friendRequestsIn || []).filter(un => un !== toUn);
      if (msg.accept && target) {
        a.friends = a.friends || []; target.friends = target.friends || [];
        if (!a.friends.includes(toUn)) a.friends.push(toUn);
        if (!target.friends.includes(me)) target.friends.push(me);
      }
      saveData();
      player.conn.send(friendStateFor(a));
      pushFriendState(toUn);
      return;
    }
    if (msg.type === 'friend_remove') {
      a.friends = (a.friends || []).filter(un => un !== toUn);
      if (target) target.friends = (target.friends || []).filter(un => un !== me);
      saveData();
      player.conn.send(friendStateFor(a));
      pushFriendState(toUn);
    }
  }

  /* ---- 三期：组队（创建/邀请好友或附近玩家/队长/离队/解散） ---- */
  function setTeamOf(un, teamId) {
    const acc = world.accounts.get(un);
    if (acc) acc.teamId = teamId;
    const on = onlineByUsername.get(un);
    if (on) on.teamId = teamId;
  }
  function handleTeam(player, msg) {
    const reject = reason => player.conn.send({ type: 'team_rejected', reason });
    const a = accountOf(player);
    if (!a) return reject('need_account');
    const me = player.usernameLower;
    if (msg.type === 'team_create') {
      if (player.teamId) return reject('already_in_team');
      const team = { id: 't' + (world.nextTeamSeq++), leader: me, members: [me] };
      world.teams.set(team.id, team);
      setTeamOf(me, team.id);
      saveData();
      return player.conn.send(teamStateFor(team));
    }
    if (msg.type === 'team_invite') {
      const team = player.teamId ? world.teams.get(player.teamId) : null;
      if (!team) return reject('no_team');
      if (team.members.length >= TEAM_MAX) return reject('team_full');
      // 目标：username（好友）或 playerId（附近玩家，须账号且 30 米内）
      let toUn = String(msg.username || '').toLowerCase();
      if (!toUn && msg.playerId) {
        const tp = world.players.get(msg.playerId);
        if (!tp || !tp.usernameLower) return reject('need_account_target');
        if (Math.hypot(tp.x - player.x, tp.z - player.z) > 30) return reject('too_far');
        toUn = tp.usernameLower;
      }
      const target = world.accounts.get(toUn);
      if (!target || toUn === me) return reject('no_such_user');
      if (target.teamId) return reject('already_in_team');
      world.teamInvites.set(toUn, { teamId: team.id, from: me, exp: Date.now() + INVITE_TTL_MS });
      const on = onlineByUsername.get(toUn);
      if (on) on.conn.send({ type: 'team_invite_received', teamId: team.id,
        from: player.username, fromName: player.name,
        leader: (world.accounts.get(team.leader) || {}).username || team.leader,
        members: team.members.length });
      return player.conn.send({ type: 'team_invite_sent', username: target.username });
    }
    if (msg.type === 'team_respond') {
      const inv = world.teamInvites.get(me);
      world.teamInvites.delete(me);
      if (!inv || inv.exp < Date.now() || inv.teamId !== msg.teamId)
        return reject('invite_expired');
      if (!msg.accept) {
        const fromOn = onlineByUsername.get(inv.from);
        if (fromOn) fromOn.conn.send({ type: 'team_invite_declined', username: player.username });
        return;
      }
      const team = world.teams.get(inv.teamId);
      if (!team) return reject('no_team');
      if (player.teamId) return reject('already_in_team');
      if (team.members.length >= TEAM_MAX) return reject('team_full');
      team.members.push(me);
      setTeamOf(me, team.id);
      saveData();
      return pushTeamState(team);
    }
    if (msg.type === 'team_leave') {
      const team = player.teamId ? world.teams.get(player.teamId) : null;
      if (!team) return reject('no_team');
      team.members = team.members.filter(un => un !== me);
      setTeamOf(me, null);
      if (!team.members.length) world.teams.delete(team.id);
      else if (team.leader === me) team.leader = team.members[0]; // 队长顺延
      saveData();
      player.conn.send({ type: 'team_state', team: null });
      return pushTeamState(team);
    }
    if (msg.type === 'team_disband') {
      const team = player.teamId ? world.teams.get(player.teamId) : null;
      if (!team) return reject('no_team');
      if (team.leader !== me) return reject('not_leader');
      for (const un of team.members) {
        setTeamOf(un, null);
        const on = onlineByUsername.get(un);
        if (on) on.conn.send({ type: 'team_state', team: null });
      }
      world.teams.delete(team.id);
      saveData();
    }
  }

  /* ---- 三期：举报 + 管理员封禁（命令接口预留，见 README） ---- */
  function handleReport(player, msg) {
    const toUn = String(msg.username || '').toLowerCase();
    if (!world.accounts.has(toUn)) 
      return player.conn.send({ type: 'report_rejected', reason: 'no_such_user' });
    world.reports.push({ from: player.username || player.name, to: toUn,
      reason: String(msg.reason || '').slice(0, 200), ts: Date.now() });
    saveData();
    player.conn.send({ type: 'report_ok', username: msg.username });
    log(`[maodou] 收到举报 -> ${toUn}（共 ${world.reports.length} 条待处理）`);
  }
  function handleAdmin(conn, msg) {
    // 需环境变量 MAODOU_ADMIN_TOKEN；未设置则接口关闭。token 不打日志。
    if (!adminToken || msg.token !== adminToken)
      return conn.send({ type: 'admin_rejected', reason: 'bad_token' });
    if (msg.type === 'admin_reports')
      return conn.send({ type: 'admin_reports_result', reports: world.reports.slice(-100) });
    const toUn = String(msg.username || '').toLowerCase();
    const target = world.accounts.get(toUn);
    if (!target) return conn.send({ type: 'admin_rejected', reason: 'no_such_user' });
    if (msg.type === 'admin_ban') {
      const minutes = Math.min(Math.max(Number(msg.minutes) || 60, 1), 60 * 24 * 30);
      target.bannedUntil = Date.now() + minutes * 60000;
      saveDataNow();
      const on = onlineByUsername.get(toUn);
      if (on) { on.conn.send({ type: 'banned', bannedUntil: target.bannedUntil }); on.conn.close(4003); }
      log(`[maodou] 管理员封禁账号 ${toUn} ${minutes} 分钟`);
      return conn.send({ type: 'admin_ok', action: 'ban', username: target.username,
        bannedUntil: target.bannedUntil });
    }
    if (msg.type === 'admin_unban') {
      target.bannedUntil = 0; saveDataNow();
      return conn.send({ type: 'admin_ok', action: 'unban', username: target.username });
    }
  }

  function onMessage(conn, msg) {
    if (msg.type === 'hello') return handleHello(conn, msg);
    if (msg.type === 'auth_register' || msg.type === 'auth_login' || msg.type === 'auth_token')
      return void handleAuth(conn, msg);
    if (msg.type.startsWith('admin_')) return handleAdmin(conn, msg);
    const player = conn.player;
    if (!player) return; // 未 hello 的消息一律忽略
    switch (msg.type) {
      case 'move': handleMove(player, msg); break;
      case 'chop': handleChop(player, msg); break;
      case 'fish_cast': handleFishCast(player, msg); break;
      case 'fish_reel': handleFishReel(player); break;
      case 'fish_cancel': player.fishing = null; break;
      case 'mine': handleMine(player, msg); break;
      case 'bike_mount': handleBikeMount(player, msg); break;
      case 'bus_board': handleBusBoard(player, msg); break;
      case 'bus_alight': handleBusAlight(player); break;
      case 'bike_dismount': handleBikeDismount(player, msg); break;
      case 'chat': handleChat(player, msg); break;
      case 'friend_search': case 'friend_request': case 'friend_respond':
      case 'friend_list': case 'friend_remove': handleFriend(player, msg); break;
      case 'team_create': case 'team_invite': case 'team_respond':
      case 'team_leave': case 'team_disband': handleTeam(player, msg); break;
      case 'report': handleReport(player, msg); break;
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
    const wasBusId = player.busId; player.busId = null;
    persistPlayer(player); // 账号背包/位置落盘
    if (player.usernameLower) saveDataNow(); // 断线立即刷盘，不等防抖
    if (player.usernameLower) {
      onlineByUsername.delete(player.usernameLower);
      const a = accountOf(player);
      if (a) for (const un of a.friends || []) pushFriendState(un);
      if (player.teamId) pushTeamState(world.teams.get(player.teamId));
    }
    world.players.delete(player.id);
    dirtyMoves.delete(player.id);
    if (wasBusId) broadcast(busSnapshot());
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
    conn.remoteAddress = socket.remoteAddress || 'unknown';
    conns.add(conn);
  });

  // 位置广播节流 + 资源重生 + 公交推进 + 心跳
  let tickCount = 0;
  const tick = setInterval(() => {
    tickCount++;
    const now0 = Date.now();
    // 公交：到站/发车事件广播（报站），乘客位置随车记账并广播给旧客户端
    for (const bus of world.buses) {
      const st = busNow(bus, now0);
      if (bus.prevState !== null && st.state !== bus.prevState) {
        broadcast({ type: 'bus_event', bus_id: bus.id,
          event: st.state === 'dwell' ? 'arrive' : 'depart',
          stopIndex: st.state === 'dwell' ? st.stopIndex : bus.prevStop,
          nextStopIndex: st.nextStopIndex, serverTime: now0 });
      }
      bus.prevState = st.state;
      if (st.state === 'dwell') bus.prevStop = st.stopIndex;
      for (const p of world.players.values()) {
        if (p.busId !== bus.id) continue;
        p.x = st.x; p.z = st.z; p.lastMoveAt = now0;
        dirtyMoves.set(p.id, { type: 'player_move', id: p.id, x: p.x, z: p.z,
          heading: p.heading, bikeId: null, busId: bus.id });
      }
    }
    if (tickCount % 5 === 0 && world.players.size) broadcast(busSnapshot());
    if (tickCount % 50 === 0)
      for (const p of world.players.values()) if (p.usernameLower) persistPlayer(p);
    if (dirtyMoves.size) {
      for (const m of dirtyMoves.values()) broadcast(m, m.id);
      dirtyMoves = new Map();
    }
    const now = Date.now();
    if (world.resources) {
      for (const r of world.resources.values()) {
        if (r.respawn_at && now >= r.respawn_at) {
          r.remaining = r.maxRemaining; r.respawn_at = null;
          broadcast({ ...publicResource(r), type: 'resource', felled: false, respawned: true });
        }
      }
    }
    // 咬钩到点通知（服务端权威时机，客户端收到才提示收竿）
    for (const p of world.players.values()) {
      const f = p.fishing;
      if (!f) continue;
      if (!f.biteSent && now >= f.biteAt) {
        f.biteSent = true;
        p.conn.send({ type: 'fish_bite', resource_id: f.spotId, window_ms: FISH_WINDOW_MS });
      } else if (now > f.windowEnd + 5000) {
        p.fishing = null; // 一直不收竿，自动收回（不扣鱼点余量）
        p.conn.send({ type: 'fish_result', caught: false, reason: 'too_late', resource_id: f.spotId });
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
      if (saveTimer) { clearTimeout(saveTimer); saveTimer = null; }
      saveDataNow();
      for (const conn of [...conns]) conn.close(1001);
      return new Promise(resolve => httpServer.close(() => resolve()));
    },
  };
}

if (import.meta.url === pathToFileURL(process.argv[1] || '').href) {
  const port = Number(process.env.PORT || 8765);
  const srv = createGameServer({
    busSpeed: Number(process.env.MAODOU_BUS_SPEED || 13),
    busDwellMs: Number(process.env.MAODOU_BUS_DWELL_MS || 7000),
  });
  srv.listen(port).then(addr => {
    console.log(`[maodou] 毛豆村联机服务端 ws://0.0.0.0:${addr.port}（零依赖，Ctrl+C 退出）`);
    console.log(`[maodou] 客户端联机：index.html?server=ws://<本机IP>:${addr.port}`);
  });
}
