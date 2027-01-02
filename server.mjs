// 毛豆村 · 联机服务端（一至七期+心愿任务v1：采集/公交/社交/经济/租地盖房/NPC任务/昼夜天气/心愿送别，零依赖，Node >= 18）
// 手写 RFC6455 WebSocket（握手/帧编解码/分片/ping-pong/close），不装任何包，
// 方便直接拷到云服务器 `node server.mjs` 运行。
//
// 权威范围：玩家加入/离开/位置广播、砍树结算（remaining/倒下/60s 重生/木材记账）、
// 钓鱼（抛竿/咬钩时机/渔获随机/鱼点余量）、挖矿（敲击/耗尽重生/矿石记账）、
// 共享单车占用与位置、公交车环线位置/停靠/乘客与车票扣豆币（全程票 0.5 豆币，访客免费）。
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
const SERVER_VERSION = '2027-01-02.1'; // 与游戏 BUILD_VERSION 对齐（GM 总览展示）
const UID_SCHEME = 2; // uid 方案标记：2=从 0001 起（旧方案 10001 起，无标记数据启动时一次性重编号）
const BOUND = 990;                 // 核心区坐标钳制（米）；扩图时放宽并同步资源清单坐标校验
/* ---- 扩图分片（2026-12-24）：500m chunk + AOI 兴趣区域 ----
   chunk 网格以出生点为中心 chunk 中心：(0,0) 覆盖 [-250,250)^2。
   编码与地名编码体系衔接：MV-<阶梯区域>-CK-<cx><cz>，101=村级域，
   坐标段 P=正/N=负+两位序号，如 MV-101-CK-P00N01；扩到镇/县领新区域号。
   AOI：空间高频广播（移动/资源/单车）只发同 chunk+邻接 chunk 且
   距事件点 ≤300m 的玩家；世界聊天/公告/身份类仍全服；presence 低频
   （5s）全服同步位置保小地图与在线人数。见 docs/扩图与分片.md。 */
export const CHUNK_SIZE = 500;
export const AOI_RADIUS = 300;
export function chunkOf(x, z) {
  return { cx: Math.floor((x + CHUNK_SIZE / 2) / CHUNK_SIZE),
           cz: Math.floor((z + CHUNK_SIZE / 2) / CHUNK_SIZE) };
}
const chunkSeg = n => (n < 0 ? 'N' : 'P') + String(Math.abs(n)).padStart(2, '0');
export function chunkCode(cx, cz) { return `MV-101-CK-${chunkSeg(cx)}${chunkSeg(cz)}`; }
export function chunkCodeAt(x, z) { const c = chunkOf(x, z); return chunkCode(c.cx, c.cz); }
export function parseChunkCode(code) {
  const m = /^MV-(\d{3})-CK-([PN])(\d{2})([PN])(\d{2})$/.exec(String(code || ''));
  if (!m) return null;
  return { region: m[1],
    cx: (m[2] === 'N' ? -1 : 1) * Number(m[3]),
    cz: (m[4] === 'N' ? -1 : 1) * Number(m[5]) };
}
export function aoiVisible(ax, az, bx, bz) { // a 能否收到 b 处空间事件
  const ca = chunkOf(ax, az), cb = chunkOf(bx, bz);
  if (Math.abs(ca.cx - cb.cx) > 1 || Math.abs(ca.cz - cb.cz) > 1) return false;
  return Math.hypot(ax - bx, az - bz) <= AOI_RADIUS;
}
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
const FISH_WINDOW_MS = 1800;       // 咬钩后提竿窗口，错过鱼跑掉
const FISH_PERFECT_MS = 550;       // 咬钩后此时间内提竿=完美（稀有/重量加成）
const FISH_EARLY_TOL_MS = 200;     // 提竿时机容忍：略早于咬钩也算咬住（延迟）
const FISH_LATE_TOL_MS = 650;      // 提竿时机容忍：窗口后宽限（延迟）
const CAST_COOLDOWN_MS = 800;
const MINE_RANGE = 6;
const MINE_COOLDOWN_MS = 350;
const ORE_RESPAWN_MS = 90000;
const ORE_HP = { stone: 3, iron: 4, copper: 4 };   // 敲击次数
/* 钓鱼图鉴：18 种北方淡水鱼虾蟹（与客户端 FISH_SPECIES 一致）。
   weight=抽取权重；kg/cm=重量(千克)/长度(厘米)随机范围；
   price=收购价（SELL_PRICES 同步）；传说鱼极低概率+全服公告。 */
export const FISH_SPECIES = [
  { id:'crucian',    rarity:'common',    weight:26,   price:5,   kg:[0.10,0.80], cm:[12,28] },
  { id:'carp',       rarity:'common',    weight:22,   price:6,   kg:[0.30,4.00], cm:[20,60] },
  { id:'grass',      rarity:'common',    weight:14,   price:7,   kg:[0.50,6.00], cm:[25,75] },
  { id:'silver',     rarity:'common',    weight:12,   price:7,   kg:[0.40,5.00], cm:[25,70] },
  { id:'whitebait',  rarity:'common',    weight:10,   price:3,   kg:[0.01,0.08], cm:[6,14] },
  { id:'gudgeon',    rarity:'common',    weight:8,    price:3,   kg:[0.01,0.06], cm:[5,11] },
  { id:'loach',      rarity:'common',    weight:7,    price:4,   kg:[0.02,0.15], cm:[8,20] },
  { id:'shrimp',     rarity:'common',    weight:9,    price:6,   kg:[0.01,0.06], cm:[4,9] },
  { id:'catfish',    rarity:'uncommon',  weight:7,    price:12,  kg:[0.30,5.00], cm:[25,80] },
  { id:'bream',      rarity:'uncommon',  weight:6,    price:10,  kg:[0.20,2.00], cm:[18,45] },
  { id:'perch',      rarity:'uncommon',  weight:5,    price:16,  kg:[0.15,1.50], cm:[15,40] },
  { id:'crab',       rarity:'uncommon',  weight:4,    price:18,  kg:[0.05,0.35], cm:[6,14] },
  { id:'eel',        rarity:'uncommon',  weight:3.5,  price:22,  kg:[0.10,0.80], cm:[25,60] },
  { id:'yellowhead', rarity:'rare',      weight:3,    price:20,  kg:[0.10,0.80], cm:[15,35] },
  { id:'river_crab', rarity:'rare',      weight:2.2,  price:35,  kg:[0.08,0.40], cm:[6,15] },
  { id:'mandarin',   rarity:'rare',      weight:1.6,  price:40,  kg:[0.30,2.50], cm:[20,50] },
  { id:'snakehead',  rarity:'rare',      weight:1.2,  price:30,  kg:[0.40,4.00], cm:[25,70] },
  { id:'turtle',     rarity:'legendary', weight:0.15, price:120, kg:[0.50,5.00], cm:[15,40] },
];
export const FISH_BY_ID = new Map(FISH_SPECIES.map(f => [f.id, f]));
export const FISH_JUNK = ['weed', 'shoe']; // 空钩杂物：水草/旧鞋，不进背包不耗鱼点
const FISH_STRUGGLE = { // 挣扎小游戏参数（稀有越难：收线更久、挣扎更猛）
  common:    { needMs:1400, surgeEvery:[900,1600], surgeMs:[350,550], tensionRate:0.55 },
  uncommon:  { needMs:2200, surgeEvery:[750,1300], surgeMs:[450,700], tensionRate:0.70 },
  rare:      { needMs:3200, surgeEvery:[600,1050], surgeMs:[550,850], tensionRate:0.85 },
  legendary: { needMs:4500, surgeEvery:[500,900],  surgeMs:[650,1000], tensionRate:1.00 },
  junk:      { needMs:700,  surgeEvery:[99999,99999], surgeMs:[0,0], tensionRate:0 },
};
/* 钓鱼四法（2026-12-24）：台钓/路亚/长钓/撒网。渔具是带耐久的实例物品
   （inventory.gear={toolId:[耐久,...]}），工作台合成/修理，交易行与面对面
   交易按实例转移（耐久随物品走）；收购站不收渔具。
   老玩家兼容：账号迁移与新注册、访客会话、单机旧存档均发简易台钓竿×1。
   精良档：稀有权重加成、杂物率减半、完美窗口+100ms、挣扎收线快10%。 */
export const FISH_GEAR = {
  platform_rod:      { method:'platform', tier:'simple' },
  platform_rod_fine: { method:'platform', tier:'fine' },
  lure_rod:          { method:'lure',     tier:'simple' },
  lure_rod_fine:     { method:'lure',     tier:'fine' },
  long_rod:          { method:'long',     tier:'simple' },
  long_rod_fine:     { method:'long',     tier:'fine' },
  cast_net:          { method:'net',      tier:'simple' },
  cast_net_fine:     { method:'net',      tier:'fine' },
};
export const GEAR_IDS = Object.keys(FISH_GEAR);
export const FISH_METHODS = {
  // biteFactor 乘基础咬钩等待；window/perfect 提竿窗口；wear 每竿耐久消耗；
  // junk 杂物率[普通,完美]；sizeExp 重量偏态指数（越小大鱼越多）；
  // struggleNeed/struggleTension 挣扎倍率
  platform: { biteFactor:1.0, windowMs:1800, perfectMs:550, wear:1,
    junk:[0.08,0.03], sizeExp:2.1, struggleNeed:1.0, struggleTension:1.0 },
  lure:     { biteFactor:0,   windowMs:1600, perfectMs:450, wear:1,
    junk:[0.05,0.02], sizeExp:1.9, struggleNeed:0.9, struggleTension:1.1 },
  long:     { biteFactor:2.2, windowMs:1500, perfectMs:450, wear:2,
    junk:[0.05,0.02], sizeExp:1.5, struggleNeed:1.35, struggleTension:1.15 },
  net:      { biteFactor:0,   windowMs:0,    perfectMs:0,   wear:3,
    junk:[0,0],       sizeExp:3.2, struggleNeed:0,   struggleTension:0 },
};
/* 各法鱼种权重倍率（乘基础 weight）：路亚专攻掠食鱼、长钓偏大鱼、
   撒网小鱼群且传说不上网、台钓均衡。未列=1。 */
export const FISH_METHOD_WEIGHTS = {
  platform: { shrimp:0.8, crab:0.7, river_crab:0.5, eel:0.6 },
  lure: { perch:6, snakehead:6, mandarin:5, catfish:3, yellowhead:1.5,
    bream:0.5, crucian:0.05, carp:0.05, grass:0.05, silver:0.05,
    whitebait:0.05, gudgeon:0.05, loach:0.05, turtle:0.02,
    shrimp:0.02, crab:0.02, river_crab:0.02, eel:0.3 },
  long: { carp:2.2, grass:2.4, silver:2.0, catfish:1.8, turtle:2.5,
    mandarin:1.5, snakehead:1.5, bream:1.2, crucian:0.7, yellowhead:0.8,
    perch:0.6, whitebait:0.2, gudgeon:0.2, loach:1.2,
    eel:3, river_crab:1.5, crab:0.8, shrimp:0.1 },
  net: { whitebait:5, gudgeon:5, loach:4, crucian:3, bream:1, silver:0.8,
    grass:0.3, carp:0.3, catfish:0.05, yellowhead:0.05, perch:0.05,
    mandarin:0.05, snakehead:0.05, turtle:0,
    shrimp:6, crab:3, river_crab:1.2, eel:0.8 },
};
export const NET_COOLDOWN_MS = 20000;   // 撒网冷却（防刷小鱼）
export const LURE_BEATS = 5;            // 路亚节奏拍数，命中 3 拍咬钩
export const LURE_HITS_NEEDED = 3;
export const LURE_BEAT_WINDOW_MS = 380; // 节奏命中容忍 ±ms
export const NET_IDEAL_MS = 1400;       // 撒网最佳时机（开网后 ms）
function sanitizeGear(obj) {
  const out = {};
  for (const k of GEAR_IDS) {
    const arr = obj && Array.isArray(obj[k]) ? obj[k] : [];
    out[k] = arr.filter(v => Number.isInteger(v) && v > 0)
      .map(v => Math.min(v, TOOL_DURABILITY)).slice(0, 999);
  }
  return out;
}
function starterGear() { const g = sanitizeGear(null);
  g.platform_rod = [TOOL_DURABILITY]; return g; }
// 选该法最好的渔具：精良优先，其次耐久最高。无则 null。
function bestGear(inv, method) {
  if (!inv || !inv.gear) return null;
  let best = null;
  for (const [id, def] of Object.entries(FISH_GEAR)) {
    if (def.method !== method) continue;
    const arr = inv.gear[id] || [];
    if (!arr.length) continue;
    const dur = Math.max(...arr);
    const cand = { toolId:id, tier:def.tier, durability:dur };
    if (!best || (cand.tier === 'fine' && best.tier !== 'fine') ||
        (cand.tier === best.tier && cand.durability > best.durability))
      best = cand;
  }
  return best;
}
// 扣耐久：扣耐久最高的那件；耗尽移除。返回 {left,broke}
function wearGear(inv, toolId, amount) {
  const arr = inv && inv.gear ? inv.gear[toolId] : null;
  if (!arr || !arr.length) return { left:0, broke:false };
  let idx = 0;
  for (let i = 1; i < arr.length; i++) if (arr[i] > arr[idx]) idx = i;
  arr[idx] -= amount;
  if (arr[idx] <= 0) { arr.splice(idx, 1); return { left:0, broke:true }; }
  return { left:arr[idx], broke:false };
}
export function rollFishCatch({ perfect = false, junkRate = null,
    forceSpecies = null, rand = Math.random, method = 'platform',
    tier = 'simple' } = {}) {
  const mp = FISH_METHODS[method] || FISH_METHODS.platform;
  let jr = junkRate === null ? (perfect ? mp.junk[1] : mp.junk[0]) : junkRate;
  if (junkRate === null && tier === 'fine') jr /= 2;
  if (!forceSpecies && rand() < jr)
    return { kind:'junk', junk:FISH_JUNK[Math.floor(rand() * FISH_JUNK.length)],
             rarity:'junk', kg:0, cm:0 };
  let sp = forceSpecies ? FISH_BY_ID.get(forceSpecies) : null;
  if (!sp) { // 完美提竿+精良渔具加成：压低常见、抬高少见/稀有/传说权重
    const boost = { common:0.75, uncommon:1.6, rare:2.4, legendary:3 };
    const fineBoost = { common:1, uncommon:1.3, rare:1.6, legendary:1.8 };
    const mw = FISH_METHOD_WEIGHTS[method] || {};
    const w = f => f.weight * (mw[f.id] ?? 1) *
      (perfect ? boost[f.rarity] : 1) *
      (tier === 'fine' ? fineBoost[f.rarity] : 1);
    const total = FISH_SPECIES.reduce((a, f) => a + w(f), 0);
    let r = rand() * total; sp = FISH_SPECIES[0];
    for (const f of FISH_SPECIES) { r -= w(f); if (r <= 0) { sp = f; break; } }
  }
  // 重量偏态分布（大鱼少见；长钓偏大、撒网偏小）；完美提竿整体偏大
  let t = Math.pow(rand(), mp.sizeExp);
  if (perfect) t = Math.min(1, t * 1.15 + 0.05);
  const kg = Math.round((sp.kg[0] + (sp.kg[1] - sp.kg[0]) * t) * 100) / 100;
  const cm = Math.round((sp.cm[0] + (sp.cm[1] - sp.cm[0]) *
    (0.25 + 0.75 * Math.sqrt(t))) * (0.95 + rand() * 0.1));
  return { kind:'fish', species:sp.id, rarity:sp.rarity, kg, cm };
}
function rollFish() { return rollFishCatch().species || 'crucian'; } // 旧调用兼容
const sanitizeCounts = (obj, keys) => {
  const out = {};
  for (const k of keys)
    out[k] = obj && Number.isInteger(obj[k]) && obj[k] >= 0 && obj[k] <= 100000 ? obj[k] : 0;
  return out;
};

/* ================= 四期经济：豆币/收购站/玩家交易/交易行 =================
   合规红线：豆币是游戏内货币，只在游戏内循环，不与人民币兑换、不提现、
   不开放真实货币购买。所有扣加服务端权威记账并持久化，客户端只发请求。 */
/* ================= 种田系统（2026-12-30，村镇共享协议） =================
   作物 wheat/corn/cabbage/maodou；种子 seed_<crop>、产物 <crop>、肥料 fertilizer。
   种子/肥料收购站只卖不回收（shop_sell 对其报专用码 not_buyback，界面四语明示）；
   产物进 SELL_PRICES 可出售；全部农物品进 TRADE_ITEM_IDS 可交易行/面对面交易。
   田格：每地块 4x4=16 格，idx 0..15，col=idx%4,row=floor(idx/4)，
   格中心 x=plot.x-4.5+col*3, z=plot.z-1.5+row*3（田区 12x12 居中偏南，
   格 2.6x2.6 留垄沟；村/镇两端必须同公式）。 */
export const FARM_CROPS = {
  cabbage: { seed:'seed_cabbage', product:'cabbage', seedPrice:4, sellPrice:9,  growMs:5*60*1000 },
  maodou:  { seed:'seed_maodou',  product:'maodou',  seedPrice:6, sellPrice:14, growMs:8*60*1000 },
  wheat:   { seed:'seed_wheat',   product:'wheat',   seedPrice:5, sellPrice:11, growMs:12*60*1000 },
  corn:    { seed:'seed_corn',    product:'corn',    seedPrice:7, sellPrice:16, growMs:18*60*1000 },
};
export const FARM_CROP_IDS = Object.keys(FARM_CROPS);
export const FARM_BUY_PRICES = { // 收购站买入价（种子+肥料）
  ...Object.fromEntries(FARM_CROP_IDS.map(c=>[FARM_CROPS[c].seed, FARM_CROPS[c].seedPrice])),
  fertilizer: 5 };
export const FARM_ITEM_IDS = [...FARM_CROP_IDS.map(c=>FARM_CROPS[c].seed),
  ...FARM_CROP_IDS.map(c=>FARM_CROPS[c].product), 'fertilizer'];
export const FARM_CELLS_PER_PLOT = 16;
export const FARM_CELL_SIZE = 2.6;
export const FARM_WATER_MS = 3*60*1000; // 浇一次保湿 3 分钟（雨天自动延长）
export function farmCellCenter(plot, idx) {
  const col = idx % 4, row = Math.floor(idx / 4);
  return { x: plot.x - 4.5 + col * 3, z: plot.z - 1.5 + row * 3, col, row };
}
export function farmStage(progress) {
  return progress >= 1 ? 3 : progress >= 0.6 ? 2 : progress >= 0.25 ? 1 : 0;
}
/* ================= 养殖系统（2026-12-30，村镇共享协议） =================
   动物 kind chicken/duck/sheep；幼崽 chick/duckling/lamb、产物
   egg/duck_egg/wool 全部进 inventory.farm 命名空间扩展。
   收购站卖幼崽（FARM_BUY_PRICES，只卖不回收：幼崽不进 SELL_PRICES，
   shop_sell 报 unknown_item）、收产物（SELL_PRICES）；全部养殖物品
   随 FARM_ITEM_IDS 进 TRADE_ITEM_IDS 可交易。
   world.ranch[plotId]={animals:{id:{kind,progress,fedUntil,productReady,
   nextProductAt,seed}}}，每地块上限 6 只，持久化；地块到期/退租清理。
   成长：喂食 fedUntil=now+5 分钟，喂食期间成长×1.6、未喂×0.5；
   成年（progress>=1）后每 productMs 产一份（productReady，未喂也产）。
   自检加速 MAODOU_RANCH_GROW_SCALE（默认 1，生产勿改）同时缩放
   成长时长与产物间隔（喂食时长不缩放）。 */
export const RANCH_KINDS = {
  chicken: { young:'chick',    product:'egg',      youngPrice:15, adultPrice:40,
             growMs:10*60*1000, productMs:4*60*1000, productPrice:8 },
  duck:    { young:'duckling', product:'duck_egg', youngPrice:18, adultPrice:48,
             growMs:12*60*1000, productMs:5*60*1000, productPrice:10 },
  sheep:   { young:'lamb',     product:'wool',     youngPrice:35, adultPrice:90,
             growMs:20*60*1000, productMs:8*60*1000, productPrice:20 },
};
export const RANCH_KIND_IDS = Object.keys(RANCH_KINDS);
export const RANCH_MAX_PER_PLOT = 6;
export const RANCH_FEED_MS = 5*60*1000; // 喂一次饱腹 5 分钟
export const RANCH_FEED_ITEMS = FARM_CROP_IDS.map(c => FARM_CROPS[c].product); // 作物产物可喂
const RANCH_YOUNG_IDS = RANCH_KIND_IDS.map(k => RANCH_KINDS[k].young);
const RANCH_PRODUCT_IDS = RANCH_KIND_IDS.map(k => RANCH_KINDS[k].product);
// 幼崽进收购站买入表（只卖不回收）、幼崽+产物进 farm 背包命名空间
for (const k of RANCH_KIND_IDS) FARM_BUY_PRICES[RANCH_KINDS[k].young] = RANCH_KINDS[k].youngPrice;
FARM_ITEM_IDS.push(...RANCH_YOUNG_IDS, ...RANCH_PRODUCT_IDS);

/* ================= 烹饪系统（2026-12-30，村镇共享协议） =================
   食谱 id = 成品物品 id（inventory.food 命名空间）；材料只用现有产出
   （鱼虾蟹/作物/鸡蛋/鸭蛋，无肉类来源故白菜炖鱼不做炖肉）。
   服务端权威：cook 校验灶台距离（工作台 12m 内或任意地块篝火 6m 内）
   + 背包材料，开始即扣料并记录 finishAt（单锅，一次一道，防刷）；
   到时 tick 自动入包并推 cook_done。账号 cooking/buff 持久化，离线
   期间到时则下次 hello 自动入包。eat 扣成品、给 buff（不叠加，新
   buff 覆盖旧 buff）：kind=speed 移速倍率 / gather 采集冷却倍率，
   服务端记录 until 并广播 player_buff。成品进 SELL_PRICES（收购站
   可卖）+ TRADE_ITEM_IDS（交易行/面对面可交易）。访客可烹饪/吃
   （会话内记账），出售/交易仍需账号（既有规则）。
   自检加速 MAODOU_COOK_SCALE（默认 1，生产勿改）缩放烹饪时长。 */
export const COOK_RECIPES = {
  grilled_fish:      { icon:'🍢', mats:{ crucian:1 },            cookMs:8000,
    sellPrice:14, buff:{ kind:'speed',  mul:1.15, durMs:120000 },
    names:{ 'zh-CN':'烤鱼', 'zh-TW':'烤魚', en:'Grilled fish', ja:'焼き魚' } },
  fish_soup:         { icon:'🍲', mats:{ crucian:1, cabbage:1 }, cookMs:12000,
    sellPrice:24, buff:{ kind:'gather', mul:1.30, durMs:180000 },
    names:{ 'zh-CN':'鱼汤', 'zh-TW':'魚湯', en:'Fish soup', ja:'魚のスープ' } },
  stir_maodou:       { icon:'🫛', mats:{ maodou:2 },             cookMs:6000,
    sellPrice:38, buff:{ kind:'speed',  mul:1.10, durMs:90000 },
    names:{ 'zh-CN':'炒毛豆', 'zh-TW':'炒毛豆', en:'Stir-fried maodou beans', ja:'枝豆炒め' } },
  egg_pancake:       { icon:'🥞', mats:{ egg:1, duck_egg:1, wheat:1 }, cookMs:10000,
    sellPrice:40, buff:{ kind:'gather', mul:1.25, durMs:180000 },
    names:{ 'zh-CN':'鸡蛋饼', 'zh-TW':'雞蛋餅', en:'Egg pancake', ja:'卵入り薄焼き餅' } },
  corn_porridge:     { icon:'🥣', mats:{ corn:1, wheat:1 },     cookMs:10000,
    sellPrice:34, buff:{ kind:'speed',  mul:1.20, durMs:180000 },
    names:{ 'zh-CN':'玉米粥', 'zh-TW':'玉米粥', en:'Corn porridge', ja:'トウモロコシ粥' } },
  cabbage_fish_stew: { icon:'🍲', mats:{ cabbage:2, carp:1 },    cookMs:14000,
    sellPrice:34, buff:{ kind:'gather', mul:1.40, durMs:240000 },
    names:{ 'zh-CN':'白菜炖鱼', 'zh-TW':'白菜燉魚', en:'Cabbage & fish stew', ja:'白菜と魚の煮込み' } },
  shrimp_egg:        { icon:'🍤', mats:{ shrimp:2, egg:1 },      cookMs:12000,
    sellPrice:30, buff:{ kind:'speed',  mul:1.25, durMs:180000 },
    names:{ 'zh-CN':'虾仁炒蛋', 'zh-TW':'蝦仁炒蛋', en:'Shrimp & egg stir-fry', ja:'エビと卵の炒め物' } },
  steamed_crab:      { icon:'🦀', mats:{ crab:1 },               cookMs:10000,
    sellPrice:28, buff:{ kind:'speed',  mul:1.20, durMs:150000 },
    names:{ 'zh-CN':'蒸螃蟹', 'zh-TW':'蒸螃蟹', en:'Steamed crab', ja:'蒸しガニ' } },
  crab_noodles:      { icon:'🍜', mats:{ river_crab:1, wheat:1 }, cookMs:16000,
    sellPrice:62, buff:{ kind:'gather', mul:1.50, durMs:300000 },
    names:{ 'zh-CN':'蟹黄面', 'zh-TW':'蟹黃麵', en:'Crab roe noodles', ja:'蟹黄（シェホアン）麺' } },
  // 节日限定食谱（2026-12-30 季节节日）：festival 字段标所属节日，非节日
  // 烹饪服务端拒绝 festival_only；buff/收购价高于普通菜。成品照常进
  // FOOD_IDS/SELL_PRICES/TRADE_ITEM_IDS，可吃可卖可交易（吃/卖不限节日）。
  jiaozi:            { icon:'🥟', mats:{ wheat:2, cabbage:1 }, cookMs:14000,
    sellPrice:52, festival:'spring_festival',
    buff:{ kind:'gather', mul:1.45, durMs:300000 },
    names:{ 'zh-CN':'饺子', 'zh-TW':'餃子', en:'Dumplings', ja:'餃子' } },
  niangao:           { icon:'🍡', mats:{ wheat:1, corn:1 }, cookMs:12000,
    sellPrice:48, festival:'spring_festival',
    buff:{ kind:'speed',  mul:1.25, durMs:240000 },
    names:{ 'zh-CN':'年糕', 'zh-TW':'年糕', en:'New Year rice cake', ja:'ニエンガオ（年糕）' } },
  zongzi:            { icon:'🍙', mats:{ wheat:1, maodou:1 }, cookMs:12000,
    sellPrice:50, festival:'dragon_boat',
    buff:{ kind:'gather', mul:1.40, durMs:300000 },
    names:{ 'zh-CN':'粽子', 'zh-TW':'粽子', en:'Zongzi', ja:'ちまき' } },
  mooncake:          { icon:'🥮', mats:{ wheat:2, egg:1 }, cookMs:14000,
    sellPrice:58, festival:'mid_autumn',
    buff:{ kind:'speed',  mul:1.30, durMs:300000 },
    names:{ 'zh-CN':'月饼', 'zh-TW':'月餅', en:'Mooncake', ja:'月餅' } },
  tangyuan:          { icon:'🍥', mats:{ wheat:1, egg:1 }, cookMs:10000,
    sellPrice:44, festival:'new_year',
    buff:{ kind:'speed',  mul:1.20, durMs:240000 },
    names:{ 'zh-CN':'汤圆', 'zh-TW':'湯圓', en:'Tangyuan', ja:'タンユエン（湯圓）' } },
};
export const FOOD_IDS = Object.keys(COOK_RECIPES);
export const COOK_STATION = { x: 6, z: -8, range: 12 }; // 村里灶台=工作台旁（与 WORKBENCH 同址）
export const CAMPFIRE_COOK_RANGE = 6; // 地块篝火旁也可烹饪
function ensureFoodInv(inv) {
  if (!inv.food || typeof inv.food !== 'object') inv.food = {};
  for (const k of FOOD_IDS)
    if (!Number.isInteger(inv.food[k]) || inv.food[k] < 0) inv.food[k] = 0;
  return inv.food;
}
function publicBuff(buff, now = Date.now()) {
  if (!buff || !COOK_RECIPES[buff.foodId] || !(buff.until > now)) return null;
  return { foodId: buff.foodId, kind: buff.kind, mul: buff.mul, until: buff.until };
}
function buffMul(player, kind) {
  const b = publicBuff(player && player.buff);
  return b && b.kind === kind ? b.mul : 1;
}
const COIN_START = 100;              // 新账号初始赠送豆币（老账号迁移补发一次）
const COIN_MAX = 10000000;           // 豆币余额上限，防溢出
const ITEM_MAX = 100000;             // 单种物资上限
const SHOP = { x: -8, z: -6, range: 12 }; // 村里收购站（乔村出生点旁）
const SELL_PRICES = { wood: 3, stone: 2, iron: 8, copper: 10,
  ...Object.fromEntries(FISH_SPECIES.map(f => [f.id, f.price])),
  ...Object.fromEntries(FARM_CROP_IDS.map(c => [FARM_CROPS[c].product, FARM_CROPS[c].sellPrice])),
  // 养殖产物收购价（幼崽不在此表=收购站不回收）
  ...Object.fromEntries(RANCH_KIND_IDS.map(k => [RANCH_KINDS[k].product, RANCH_KINDS[k].productPrice])),
  // 烹饪成品收购价（进 ITEM_IDS/TRADE_ITEM_IDS：可卖可交易）
  ...Object.fromEntries(FOOD_IDS.map(k => [k, COOK_RECIPES[k].sellPrice])) };
const ITEM_IDS = Object.keys(SELL_PRICES); // 收购站只收这些（渔具不收）
const TRADE_ITEM_IDS = [...new Set([...ITEM_IDS, ...GEAR_IDS, ...FARM_ITEM_IDS])]; // 交易行/面对面可交易（含渔具与农物品：种子/产物/肥料）
const TRADE_RANGE = 12;              // 面对面交易距离（米）
const TRADE_REQUEST_TTL_MS = 30000;
const MARKET_FEE_RATE = 0.05;        // 交易行手续费 5%（向上取整，豆币回收销毁）
const MARKET_MAX_LISTINGS_PER_USER = 20;
const MARKET_DURATIONS_MS = [3600e3, 24 * 3600e3, 72 * 3600e3];
const validQty = (v, max = ITEM_MAX) => Number.isInteger(v) && v >= 1 && v <= max;
const validCoins = v => Number.isInteger(v) && v >= 0 && v <= COIN_MAX; // 交易报价/价格保持整数
// 豆币余额可带一位小数（公交票 0.5）；统一四舍五入到 0.1 防浮点漂移
const roundCoins = v => Math.round((Number(v) || 0) * 10) / 10;
const validCoinBalance = v => Number.isFinite(v) && v >= 0 && v <= COIN_MAX;
function ensureFarmInv(inv) {
  if (!inv.farm || typeof inv.farm !== 'object') inv.farm = {};
  for (const k of FARM_ITEM_IDS)
    if (!Number.isInteger(inv.farm[k]) || inv.farm[k] < 0) inv.farm[k] = 0;
  return inv.farm;
}
function itemCount(inv, item) {
  if (!inv) return 0;
  if (FOOD_IDS.includes(item)) return ensureFoodInv(inv)[item] | 0;
  if (FARM_ITEM_IDS.includes(item)) return ensureFarmInv(inv)[item] | 0;
  if (item === 'wood') return inv.wood | 0;
  if (GEAR_IDS.includes(item)) return (inv.gear && inv.gear[item] || []).length;
  if (FISH_SPECIES.some(f => f.id === item)) return (inv.fish && inv.fish[item]) | 0;
  return (inv.ores && inv.ores[item]) | 0;
}
// 渔具按实例转移：加时 durs 给耐久数组（缺省满耐久）；减时先出耐久最低的，
// 返回被移走的耐久数组（交易/挂单托管据此保留耐久）。
function addItemTo(inv, item, delta, durs = null) {
  if (FOOD_IDS.includes(item)) { ensureFoodInv(inv)[item] += delta; return null; }
  if (FARM_ITEM_IDS.includes(item)) { ensureFarmInv(inv)[item] += delta; return null; }
  if (item === 'wood') { inv.wood += delta; return null; }
  if (GEAR_IDS.includes(item)) {
    if (!inv.gear) inv.gear = sanitizeGear(null);
    if (!Array.isArray(inv.gear[item])) inv.gear[item] = [];
    const arr = inv.gear[item];
    if (delta > 0) {
      for (let i = 0; i < delta; i++)
        arr.push(durs && Number.isInteger(durs[i])
          ? Math.max(1, Math.min(durs[i], TOOL_DURABILITY)) : TOOL_DURABILITY);
      return null;
    }
    const removed = [];
    arr.sort((a, b) => a - b);
    for (let i = 0; i < -delta && arr.length; i++) removed.push(arr.shift());
    return removed;
  }
  if (FISH_SPECIES.some(f => f.id === item)) { inv.fish[item] += delta; return null; }
  inv.ores[item] += delta; return null;
}

/* ================= 工作台合成与工具 =================
   工作台在乔村出生点旁 (6,-8)，与收购站 (-8,-6) 对侧；配方扣木头+石头，
   工具耐久 100，重新合成同工具覆盖耐久至 100（材料照扣）。访客可合成，
   服务端记账但不云存；账号工具随背包持久化。 */
const WORKBENCH = { x: 6, z: -8, range: 12 };
const RECIPES = {
  stone_axe: { wood: 3, stone: 2 },
  stone_pick: { wood: 3, stone: 3 },
  // 钓鱼四法渔具（简易/精良；精良材料更贵、捕获加成见 FISH_METHODS）
  platform_rod:      { wood: 4, stone: 1 },
  platform_rod_fine: { wood: 6, iron: 2, copper: 1 },
  lure_rod:          { wood: 3, iron: 2 },
  lure_rod_fine:     { wood: 4, iron: 3, copper: 2 },
  long_rod:          { wood: 8, stone: 2 },
  long_rod_fine:     { wood: 10, iron: 2, copper: 2 },
  cast_net:          { wood: 6, stone: 2 },
  cast_net_fine:     { wood: 8, iron: 2, copper: 3 },
};
// 渔具修理（工作台）：恢复耐久最低的一件至满
const REPAIR_COSTS = { simple: { wood: 1 }, fine: { wood: 2, iron: 1 } };
const TOOL_DURABILITY = 100;
const TOOL_IDS = ['stone_axe', 'stone_pick']; // 耐久型工具（渔具走 gear 实例）
function sanitizeTools(obj) {
  const out = {};
  for (const k of TOOL_IDS)
    out[k] = obj && Number.isInteger(obj[k]) && obj[k] > 0
      ? Math.min(obj[k], TOOL_DURABILITY) : 0;
  return out;
}
const toolsSummary = p => ({
  stone_axe: !!(p && p.tools && p.tools.stone_axe > 0),
  stone_pick: !!(p && p.tools && p.tools.stone_pick > 0),
});

/* ================= 五期：租地盖房 =================
   24 块 16×16 米宅基地环绕乔村出生点（中心距出生点 56~103 米），
   选址实测避开道路（地块边缘距路中心线 ≥9.9 米）、真实建筑、浍河、
   出生点/公交站/工作台/收购站；客户端同常量硬编码，并排除程序化民房/树木压地。
   规则（界面明示）：200 豆币租 7 天、一人限租 1 块、续租每次 +7 天
   （到期时间最多提前续到 28 天后）、提前退租不退租金、到期/退租整栋打包进房屋模型包。
   建造：2 米网格（8×8 格）、主人或同队队友可建/拆、材料服务端扣、
   拆除返还一半材料（向下取整）给地块主人、每块建筑上限 200 件。
   访客只能看，租地/建造账号专属（need_account）。租约与建筑持久化。 */
const PLOT_SIZE = 16, PLOT_CELL = 2, PLOT_GRID = 8;
const PLOTS = [
  [-40,-40],[-40,40],[40,40],[50,-30],[-60,0],[0,-60],[60,0],[-20,60],
  [-70,-30],[-70,30],[-30,-70],[30,70],[70,30],[80,-20],[-60,-60],[-60,60],
  [60,-60],[60,60],[-40,80],[-90,0],[0,-90],[-10,90],[90,10],[-90,-50],
].map(([x,z],i)=>({ id:'plot-'+(i+1), n:i+1, x, z, size:PLOT_SIZE }));
const PLOT_BY_ID = new Map(PLOTS.map(pl=>[pl.id,pl]));
const PLOT_RENT_COINS = 200;
const PLOT_RENT_MS = 7*24*3600*1000;
const PLOT_MAX_AHEAD_MS = 28*24*3600*1000; // 续租上限：到期最多到 28 天后
const PLOT_MAX_BUILDINGS = 200;
const PLOT_RENT_RANGE = 14;   // 租/续/退：玩家到地块矩形距离（米）
const PLOT_BUILD_RANGE = 10;  // 建/拆：玩家到地块矩形距离（米）
// 建造件：group=同格同层占用槽；cost 只收木头/石头（与采集经济挂钩）
const BUILD_PIECES = {
  foundation:{ group:'base',      cost:{ wood:2, stone:2 } },
  floor:     { group:'base',      cost:{ wood:3 } },
  wall:      { group:'structure', cost:{ wood:4 } },
  door_wall: { group:'structure', cost:{ wood:5 } },
  window_wall:{ group:'structure',cost:{ wood:3, stone:1 } },
  fence:     { group:'structure', cost:{ wood:2 } },
  roof:      { group:'top',       cost:{ wood:6, stone:1 } },
  campfire:  { group:'decor',     cost:{ wood:3, stone:2 } },
  chest:     { group:'decor',     cost:{ wood:5, stone:1 } },
  table:     { group:'decor',     cost:{ wood:3 } },
};
const BUILD_PIECE_IDS = Object.keys(BUILD_PIECES);
function plotRectDist(px,pz,plot){
  const dx=Math.max(Math.abs(px-plot.x)-plot.size/2,0);
  const dz=Math.max(Math.abs(pz-plot.z)-plot.size/2,0);
  return Math.hypot(dx,dz);
}



/* ================= 七期：昼夜 + 天气（服务端权威） =================
   昼夜：游戏内一天默认 24 分钟真实时间（MAODOU_DAY_MS 可调）；服务端只下发
   dayMs + dayOffsetMs + serverTime，客户端同公式推算游戏时钟，全服同步。
   GM 改时间 = 改 dayOffsetMs 后广播 env。单机客户端用本地时钟同公式。
   天气：服务端状态机 sunny/cloudy/rain/heavy_rain/fog，每 3~6 分钟
   （MAODOU_WEATHER_MIN_MS/MAX_MS 可调，自检用短间隔）按转移权重切换并广播
   weather；welcome 下发当前天气。雨天钓鱼咬钩等待缩短（见 handleFishCast）。 */
export const DAY_MS_DEFAULT = 24 * 60 * 1000;
export const WEATHER_TYPES = ['sunny', 'cloudy', 'rain', 'heavy_rain', 'fog'];
const WEATHER_NEXT = {
  sunny:      [['cloudy', 5], ['fog', 1], ['rain', 1]],
  cloudy:     [['sunny', 4], ['rain', 3], ['fog', 1]],
  rain:       [['cloudy', 4], ['heavy_rain', 2], ['sunny', 1]],
  heavy_rain: [['rain', 4], ['cloudy', 2]],
  fog:        [['sunny', 3], ['cloudy', 3]],
};
export function nextWeather(cur, rand = Math.random) {
  const opts = WEATHER_NEXT[cur] || WEATHER_NEXT.sunny;
  const total = opts.reduce((a, o) => a + o[1], 0);
  let r = rand() * total;
  for (const [w, weight] of opts) { r -= weight; if (r <= 0) return w; }
  return opts[opts.length - 1][0];
}
export function gameTimeAt(now, dayMs = DAY_MS_DEFAULT, dayOffsetMs = 0) {
  const ms = ((now + dayOffsetMs) % dayMs + dayMs) % dayMs;
  const frac = ms / dayMs;
  const minutes = frac * 24 * 60;
  const hour = Math.floor(minutes / 60), minute = Math.floor(minutes % 60);
  return { frac, hour, minute, minutes,
           isNight: hour >= 22 || hour < 6,
           isDay: hour >= 7 && hour < 18 };
}
export function weatherFishFactor(weather) {
  return weather === 'heavy_rain' ? 0.55 : weather === 'rain' ? 0.7 : 1;
}

/* ================= 季节与节日（2026-12-30，村镇共享协议） =================
   真实日期映射（Asia/Shanghai、北半球），服务端权威：envSnapshot 带
   season/festival，welcome 与 weather 广播自动带上，季节/节日变化时
   广播 type:'env'。season: spring(3-5月)/summer(6-8)/autumn(9-11)/
   winter(12-2)。festival: null | new_year(12/31-1/2) |
   spring_festival(农历正月初一前2天至后4天) | dragon_boat(端午±1天) |
   mid_autumn(中秋±1天)；农历节日日期表 2026-2028（表外年份无农历
   节日，明示不猜）。覆盖优先级：GM 临时覆盖 > 环境变量
   MAODOU_SEASON_OVERRIDE / MAODOU_FESTIVAL_OVERRIDE（'none'=无节日）
   > 真实日期；GM 传 'auto' 清除临时覆盖。作物季节倍率叠加浇水/雨/
   施肥（farmAdvance）；节日食谱见 COOK_RECIPES 的 festival 字段；
   节日任务每账号每节日一次（账号 festivalTasks 按 festival:年份键）。 */
export const SEASONS = ['spring', 'summer', 'autumn', 'winter'];
export const FESTIVALS = ['new_year', 'spring_festival', 'dragon_boat', 'mid_autumn'];
export const FESTIVAL_DATES = { // 农历节日正日（Asia/Shanghai 日期）
  spring_festival: { 2026:'2026-02-17', 2027:'2027-02-06', 2028:'2028-01-26' },
  dragon_boat:     { 2026:'2026-06-19', 2027:'2027-06-09', 2028:'2028-05-28' },
  mid_autumn:      { 2026:'2026-09-25', 2027:'2027-09-15', 2028:'2028-10-03' },
};
const FESTIVAL_WINDOW = { spring_festival:[-2,4], dragon_boat:[-1,1],
  mid_autumn:[-1,1] }; // [正日前天数, 正日后天数]（含正日）
export const FESTIVAL_TASK_REWARD = 50; // 节日任务奖励豆币
export const SEASON_CROP_FACTORS = { // 未列作物=1；winter 全体 0.6 但 cabbage=1
  spring: { maodou:1.5, cabbage:1.3 },
  summer: { corn:1.5, maodou:1.2 },
  autumn: { wheat:1.5, corn:1.2 },
  winter: { cabbage:1.0, maodou:0.6, wheat:0.6, corn:0.6 },
};
export function seasonCropFactor(season, crop) {
  const t = SEASON_CROP_FACTORS[season];
  return t && typeof t[crop] === 'number' ? t[crop] : 1;
}
export function seasonCropFactors(season) { // 当前季节四作物倍率（welcome 下发）
  return Object.fromEntries(FARM_CROP_IDS.map(c => [c, seasonCropFactor(season, c)]));
}
function shanghaiParts(now) { // Asia/Shanghai（UTC+8 无夏令时）年月日
  const d = new Date(now + 8 * 3600 * 1000);
  return { y:d.getUTCFullYear(), m:d.getUTCMonth() + 1, d:d.getUTCDate() };
}
export function seasonAt(now = Date.now()) {
  const { m } = shanghaiParts(now);
  return m >= 3 && m <= 5 ? 'spring' : m >= 6 && m <= 8 ? 'summer'
    : m >= 9 && m <= 11 ? 'autumn' : 'winter';
}
// 节日实例：{festival, year, key:'festival:year'} 或 null。new_year 跨年
// 窗口 12/31-1/2 归次年（12/31/2026 与 1/1/2027 同一节日实例）。
export function festivalInfoAt(now = Date.now()) {
  const { y, m, d } = shanghaiParts(now);
  if ((m === 12 && d === 31) || (m === 1 && d <= 2)) {
    const year = m === 12 ? y + 1 : y;
    return { festival:'new_year', year, key:'new_year:' + year };
  }
  const todayMs = Date.UTC(y, m - 1, d);
  for (const [festival, table] of Object.entries(FESTIVAL_DATES)) {
    for (const [yearS, dateS] of Object.entries(table)) {
      const [yy, mm, dd] = dateS.split('-').map(Number);
      const diff = Math.round((todayMs - Date.UTC(yy, mm - 1, dd)) / 86400000);
      const [before, after] = FESTIVAL_WINDOW[festival];
      if (diff >= before && diff <= after)
        return { festival, year:Number(yearS), key:festival + ':' + yearS };
    }
  }
  return null;
}
export function festivalAt(now = Date.now()) {
  const info = festivalInfoAt(now);
  return info ? info.festival : null;
}

/* ================= 六期：NPC村民 + 任务系统 =================
   NPC 巡逻是时间的确定性函数（同公交思路）：服务端与客户端同公式，
   welcome 下发 NPC 清单+serverTime，客户端本地推算位置渲染，
   服务端用同一公式判接取/交付距离（权威），无需广播位置。
   任务：主线 6 环串联（新账号自动接第一环，交付后自动接下一环）、
   支线 6、日常 3（Asia/Shanghai 自然日重置；自检可用
   MAODOU_DAILY_RESET_MS 改为毫秒间隔）。访客可看对话，接任务 need_account。
   交付扣物品、地点到达服务端判距、奖励服务端发，防刷。 */
const NPCS = [
  // id, 家坐标, 巡逻终点, 速度 m/s, 相位偏移 ms
  { id:'chief',      x:5,    z:7,    px:10,   pz:10,   speed:0.7, phase:0 },
  { id:'shopkeeper', x:-11,  z:-2,   px:-13,  pz:2,    speed:0.6, phase:3000 },
  { id:'smith',      x:10,   z:-4,   px:12,   pz:-9,   speed:0.6, phase:6000 },
  { id:'driver',     x:12,   z:-11,  px:19,   pz:-18,  speed:0.8, phase:1000 },
  { id:'fisher',     x:438,  z:538,  px:455,  pz:552,  speed:0.7, phase:5000 },
  { id:'farmer',     x:-95,  z:62,   px:-82,  pz:74,   speed:0.7, phase:2000 },
  { id:'worker',     x:638,  z:-264, px:656,  pz:-282, speed:0.8, phase:4000 },
  { id:'guide',      x:-718, z:-940, px:-738, pz:-958, speed:0.8, phase:7000 },
];
const NPC_BY_ID = new Map(NPCS.map(n=>[n.id,n]));
export function npcPosAt(npc, now = Date.now(), dayMs = DAY_MS_DEFAULT, dayOffsetMs = 0) {
  if (gameTimeAt(now, dayMs, dayOffsetMs).isNight)
    return { x: npc.x, z: npc.z, heading: Math.PI, moving: false, resting: true };
  const dx = npc.px - npc.x, dz = npc.pz - npc.z;
  const len = Math.hypot(dx, dz);
  if (len < 0.01) return { x: npc.x, z: npc.z, heading: Math.PI, moving: false };
  const period = 2 * len / npc.speed * 1000; // 往返一周期 ms
  let t = ((now + npc.phase) % period) / period; // 0~1
  const k = t < 0.5 ? t * 2 : 2 - t * 2;         // 三角波往返
  const dir = t < 0.5 ? 1 : -1;
  return { x: npc.x + dx * k, z: npc.z + dz * k,
           heading: Math.atan2(dx * dir, dz * dir), moving: true };
}
const QUEST_NPC_RANGE = 10; // 接取/交付距 NPC 上限（米）
const QUESTS = [
  // 主线链（chain 顺序，交付自动接下一环）
  { id:'m1', kind:'main', giver:'chief', obj:{type:'deliver',item:'wood',qty:3},
    reward:{coins:30,items:{stone:2}} },
  { id:'m2', kind:'main', giver:'smith', obj:{type:'own_tool',tool:'stone_axe'},
    reward:{coins:40} },
  { id:'m3', kind:'main', giver:'fisher', obj:{type:'deliver_any_fish',qty:1},
    reward:{coins:50} },
  { id:'m4', kind:'main', giver:'shopkeeper', obj:{type:'sell_count',qty:1},
    reward:{coins:40} },
  { id:'m5', kind:'main', giver:'chief', obj:{type:'rent_plot'},
    reward:{coins:60} },
  { id:'m6', kind:'main', giver:'chief', obj:{type:'build_count',qty:3},
    reward:{coins:80,items:{wood:10}} },
  // 支线
  { id:'s1', kind:'side', giver:'shopkeeper', obj:{type:'deliver',item:'stone',qty:5},
    reward:{coins:35} },
  { id:'s2', kind:'side', giver:'driver', obj:{type:'visit',x:-8,z:-6,r:8},
    reward:{coins:60} },
  { id:'s3', kind:'side', giver:'farmer', obj:{type:'visit',x:-40,z:80,r:18},
    reward:{coins:45,items:{wood:5}} },
  { id:'s4', kind:'side', giver:'worker', obj:{type:'deliver',item:'iron',qty:2},
    reward:{coins:70} },
  { id:'s5', kind:'side', giver:'guide', obj:{type:'talk',npc:'fisher'},
    reward:{coins:50} },
  { id:'s6', kind:'side', giver:'chief', obj:{type:'social'},
    reward:{coins:50} },
  // 日常（每日重置）
  { id:'d1', kind:'daily', giver:'chief', obj:{type:'deliver',item:'wood',qty:5},
    reward:{coins:25} },
  { id:'d2', kind:'daily', giver:'shopkeeper', obj:{type:'deliver',item:'stone',qty:3},
    reward:{coins:20} },
  { id:'d3', kind:'daily', giver:'farmer', obj:{type:'deliver_any_fish',qty:1},
    reward:{coins:30} },
];
const QUEST_BY_ID = new Map(QUESTS.map(q=>[q.id,q]));
const MAIN_CHAIN = QUESTS.filter(q=>q.kind==='main').map(q=>q.id);
/* ================= 心愿任务 v1：还没走的人 =================
   《灵魂旅途》式情感主线：3 位虚构心愿 NPC，黄昏 17:00~20:00 游戏时间出现，
   其余时间只留纪念物痕迹。每人 3 步小事（收集/跑腿/互动，复用任务目标类型），
   做完回其身边告别送别；送别后对该玩家不再出现，纪念物常驻。
   奖励不是豆币：故事+纪念物+称号「送行人」(title='ferryman')。
   状态存账号 a.wishes={active:{wid:{step,acceptedAt}},done:{wid:ts},title}。
   访客可看不可接（need_account）。不提真实逝者，蔡奶奶彩蛋不在本期。 */
export const WISH_WINDOW = { fromMin: 17 * 60, toMin: 20 * 60 }; // 黄昏出现时段
export const WISH_NPCS = [
  { id:'carpenter', x:24, z:26, memorial:'chair', steps:[
    { obj:{type:'deliver',item:'wood',qty:3} },        // 修风筝骨架要细木条
    { obj:{type:'talk',npc:'chief'} },                 // 问村长孩子们在哪放风筝
    { obj:{type:'visit',x:0,z:0,r:8} } ] },            // 村口空地把风筝交出去
  { id:'river_elder', x:428, z:528, memorial:'rod', steps:[
    { obj:{type:'deliver_any_fish',qty:1} },           // 最后钓一条浍河的鱼
    { obj:{type:'talk',npc:'fisher'} },                // 把钓竿的心意传给赵渔翁
    { obj:{type:'visit',x:455,z:552,r:10} } ] },       // 河边看一次日落
  { id:'teacher', x:-28, z:22, memorial:'book', steps:[
    { obj:{type:'deliver',item:'wood',qty:2} },        // 木板夹住散页的旧书
    { obj:{type:'visit',x:-8,z:-6,r:8} },              // 去收购站取包书的纸
    { obj:{type:'visit',x:5,z:7,r:10} } ] },           // 村口听孩子读一段书
];
const WISH_BY_ID = new Map(WISH_NPCS.map(w=>[w.id,w]));
const WISH_RANGE = 10; // 接取/交付/告别距心愿 NPC 上限（米）
export function wishVisibleAt(now = Date.now(), dayMs = DAY_MS_DEFAULT, dayOffsetMs = 0) {
  const m = gameTimeAt(now, dayMs, dayOffsetMs).minutes;
  return m >= WISH_WINDOW.fromMin && m < WISH_WINDOW.toMin;
}

function shanghaiDayKey(now = Date.now()) {
  // Asia/Shanghai 自然日（UTC+8，无夏令时）
  return new Date(now + 8 * 3600 * 1000).toISOString().slice(0, 10);
}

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
const USERNAME_RE = /^[\w\u4e00-\u9fff\u3040-\u309f\u30a0-\u30ff\uff66-\uff9f-]{3,16}$/u;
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
      const hx = dx + Math.cos(heading) * (i - 1) * 1.6;
      const hz = dz - Math.sin(heading) * (i - 1) * 1.6;
      bikes.set(id, {
        id, x: hx, z: hz, heading, riderId: null,
        homeX: hx, homeZ: hz, homeHeading: heading, idleSince: null,
      });
    }
  }
  return bikes;
}

/* ================= 公交车（环线，服务端权威） =================
   站点环线：乔村→北社→南山路口→东坊→河西线→浍河边→回乔村。
   路线途经点沿道路骨架折线取点，
   东坊与浍河边为支线折返（到站停靠后原路返回主线）。
   车票：上车消耗 0.5 豆币、全程票价（坐任意站下车不再扣，下车再上重新买票）；
   访客无钱包，免费乘车（不破坏访客体验），注册账号后正常购票。 */
const BUS_FARE_COINS = 0.5;        // 全程票价：0.5 豆币
const REPORT_CATEGORIES = ['abuse', 'hack', 'cheat', 'other']; // 举报类型：辱骂/开挂/作弊/其他
const BUS_COUNT = 2;               // 2 辆车错开半圈（可扩展：改数量即增减班次）
const BUS_BOARD_RANGE = 9;         // 上车距离校验（客户端 7，放宽容忍延迟）
const BUS_STOPS = [ // [id, 站名key, x, z]（站名四语在客户端 I18N）
  ['busstop-1', 'qiaocun', 16, -15],
  ['busstop-2', 'beishe', -191, -501],
  ['busstop-3', 'nanshan', -728, -950],
  ['busstop-4', 'dongfang', 648, -274],
  ['busstop-5', 'hexi', 249, 486],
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
  const sharedResources = { map: null, adopted: new Set() };
  const sharedBikes = initialBikes();
  return {
    players: new Map(),   // id -> player
    chunkIndex: new Map(), // 'cx,cz' -> Set<playerId>（AOI 候选索引）
    // 访客与注册账号同一房间互可见：资源/单车全村共享一份状态
    resourcesByGroup: { guest: sharedResources, account: sharedResources },
    bikesByGroup: { guest: sharedBikes, account: sharedBikes },
    buses: [],            // [{id, offsetMs, prevState, prevStop}]，位置由时间线推算
    busEpoch: Date.now(),
    nextPlayerSeq: 1,
    accounts: new Map(),  // usernameLower -> account（持久化）
    teams: new Map(),     // teamId -> {id,leader,members:[usernameLower]}（持久化）
    reports: [],          // 举报记录（持久化，管理员处理）
    teamInvites: new Map(), // usernameLower -> {teamId,from,exp}（内存）
    listings: new Map(),  // listingId -> 交易行挂单（持久化，物资托管扣除）
    economyLog: [],       // 交易/成交流水（持久化，封顶 500）
    trades: new Map(),    // tradeId -> 面对面交易会话（内存）
    tradeRequests: new Map(), // usernameLower -> {tradeId,from,exp}（内存）
    nextListingSeq: 1,
    nextTradeSeq: 1,
    nextUid: 1,           // 数字用户ID分配器（持久化，从 0001 起）
    uidScheme: UID_SCHEME, // uid 方案标记（持久化，见 loadData 一次性迁移）
    plots: new Map(),     // plotId -> 租约 {ownerLower,ownerName,uid,name,rentedAt,expiresAt,buildings[]}（持久化）
    farm: {},             // plotId -> {cells:{idx:{state,crop,progress,wateredUntil,fertilized,plantedAt}}}（持久化）
    ranch: {},            // plotId -> {animals:{id:{kind,progress,fedUntil,productReady,nextProductAt,seed}}}（持久化）
    nextAnimalSeq: 1,     // 养殖动物 id 分配器（持久化，防重启撞 id）
    lastFarmTick: 0,      // 上次生长结算时间戳（持久化，重启补算离线时长；养殖共用同一 tick）
    nextBuildingSeq: 1,
    nextHouseSeq: 1,      // 房屋打包模型 id 分配器（持久化）
    gmAudit: [],          // GM 操作审计（持久化，封顶 500）
    nextAccountSeq: 1,
    nextTeamSeq: 1,
    env: { weather: 'sunny', weatherSince: Date.now(), weatherUntil: 0,
           dayOffsetMs: 0 },
  };
}

function publicPlayer(p) {
  return { id: p.id, uid: p.uid ?? null, name: p.name, username: p.username || null,
           x: p.x, z: p.z, heading: p.heading, chunk: chunkCodeAt(p.x, p.z),
           bikeId: p.bikeId, busId: p.busId || null, teamId: p.teamId || null,
           title: p.title || null, // 主称号（送行人/浍河渔王），无则 null
           titles: Array.isArray(p.titles) ? [...p.titles] : (p.title ? [p.title] : []),
           buff: publicBuff(p.buff), // 烹饪 buff（过期=null，旧客户端忽略）
           tools: toolsSummary(p) };
}
function publicResource(r) {
  return { id: r.id, type: r.type, resource_type: r.type, kind: r.kind || null, x: r.x, z: r.z, remaining: r.remaining, // x/z 供毛豆镇 Godot 按村坐标渲染资源（旧客户端忽略）
           respawn_at: r.respawn_at, state: r.respawn_at ? 'gone' : 'alive' };
}
const publicTree = publicResource; // 一期字段兼容
function publicInventory(p) {
  return { wood: p.wood, fish: { ...p.fish }, ores: { ...p.ores }, coins: roundCoins(p.coins),
           farm: { ...ensureFarmInv(p) }, food: { ...ensureFoodInv(p) },
           tools: sanitizeTools(p.tools), gear: sanitizeGear(p.gear) };
}
function publicBike(b) {
  return { id: b.id, x: b.x, z: b.z, heading: b.heading, riderId: b.riderId };
}

export function createGameServer({ log = console.log, busSpeed = 13, busDwellMs = 7000,
  dataFile = process.env.MAODOU_DATA ||
    path.join(path.dirname(fileURLToPath(import.meta.url)), 'maodou-data.json'),
  adminToken = process.env.MAODOU_ADMIN_TOKEN || '',
  gmUsers = process.env.MAODOU_GM_USERS || '',
  // 租地参数可由环境变量覆盖（自检用短租期/低租金/小上限；生产默认 200豆币/7天/200件）
  plotRentCoins = Number(process.env.MAODOU_PLOT_RENT_COINS) || PLOT_RENT_COINS,
  plotRentMs = Number(process.env.MAODOU_PLOT_RENT_MS) || PLOT_RENT_MS,
  plotMaxBuildings = Number(process.env.MAODOU_PLOT_MAX_BUILDINGS) || PLOT_MAX_BUILDINGS,
  // 日常任务重置：默认 Asia/Shanghai 自然日；>0 时改为毫秒间隔（自检用）
  dailyResetMs = Number(process.env.MAODOU_DAILY_RESET_MS) || 0,
  dayMs = Number(process.env.MAODOU_DAY_MS) || DAY_MS_DEFAULT,
  weatherMinMs = Number(process.env.MAODOU_WEATHER_MIN_MS) || 3 * 60 * 1000,
  weatherMaxMs = Number(process.env.MAODOU_WEATHER_MAX_MS) || 6 * 60 * 1000,
  // 钓鱼自检旋钮（生产默认：咬钩 1.5~6s、杂物率按完美与否 3%/8%、不强制鱼种）
  fishBiteMinMs = Number(process.env.MAODOU_FISH_BITE_MIN_MS) || FISH_BITE_MIN_MS,
  fishBiteMaxMs = Number(process.env.MAODOU_FISH_BITE_MAX_MS) || FISH_BITE_MAX_MS,
  fishJunkRate = process.env.MAODOU_FISH_JUNK_RATE !== undefined
    ? Number(process.env.MAODOU_FISH_JUNK_RATE) : null,
  fishForceSpecies = process.env.MAODOU_FISH_FORCE_SPECIES || null,
  lureBeatMs = Number(process.env.MAODOU_LURE_BEAT_MS) || 1100,
  netIdealMs = Number(process.env.MAODOU_NET_IDEAL_MS) || NET_IDEAL_MS,
  netCooldownMs = process.env.MAODOU_NET_COOLDOWN_MS !== undefined
    ? Number(process.env.MAODOU_NET_COOLDOWN_MS) : NET_COOLDOWN_MS,
  // 种田自检旋钮：MAODOU_FARM_GROW_SCALE 缩短生长时长（默认 1，生产勿改）；
  // MAODOU_FARM_TICK_MS 生长结算间隔（默认 20 秒）
  farmGrowScale = Number(process.env.MAODOU_FARM_GROW_SCALE) || 1,
  farmTickMs = Number(process.env.MAODOU_FARM_TICK_MS) || 20000,
  // 养殖自检旋钮：MAODOU_RANCH_GROW_SCALE 缩短成长/产物间隔（默认 1，生产勿改）
  ranchGrowScale = Number(process.env.MAODOU_RANCH_GROW_SCALE) || 1,
  // 烹饪自检旋钮：MAODOU_COOK_SCALE 缩短烹饪时长（默认 1，生产勿改）
  cookScale = Number(process.env.MAODOU_COOK_SCALE) || 1,
  // 季节/节日覆盖（自检/活动用，生产默认真实日期）：'none'=无节日
  seasonOverride = process.env.MAODOU_SEASON_OVERRIDE || null,
  festivalOverride = process.env.MAODOU_FESTIVAL_OVERRIDE || null,
  tokenTtlMs = TOKEN_TTL_MS } = {}) {
  // GM 名单只来自环境变量 MAODOU_GM_USERS（逗号分隔用户名），代码不写死任何账号
  const gmUserSet = new Set(
    (Array.isArray(gmUsers) ? gmUsers : String(gmUsers).split(','))
      .map(v => String(v).trim().toLowerCase()).filter(Boolean));
  const isGMUsername = un => !!un && gmUserSet.has(String(un).toLowerCase());
  const world = createWorld();
  const busTimeline = buildBusTimeline(busSpeed, busDwellMs);
  for (let i = 0; i < BUS_COUNT; i++)
    world.buses.push({ id: 'bus-' + (i + 1),
      offsetMs: Math.floor(busTimeline.cycleMs * i / BUS_COUNT),
      prevState: null, prevStop: null });
  const busNow = (bus, now = Date.now()) => busStateAt(busTimeline, bus, now, world.busEpoch);
  const busPassengers = (busId, group) =>
    [...world.players.values()].filter(p => p.busId === busId).map(p => p.id);
  const publicBus = (bus, now = Date.now(), group = 'account') => {
    const st = busNow(bus, now);
    return { id: bus.id, x: Math.round(st.x * 10) / 10, z: Math.round(st.z * 10) / 10,
      heading: Math.round(st.heading * 1000) / 1000, state: st.state,
      stopIndex: st.stopIndex, nextStopIndex: st.nextStopIndex,
      dwellLeftMs: st.dwellLeftMs || 0, etaNextMs: st.etaNextMs || 0,
      passengers: busPassengers(bus.id, group) };
  };
  const busSnapshot = (group = 'account') => ({ type: 'bus', serverTime: Date.now(),
    busEpoch: world.busEpoch, fareCoins: BUS_FARE_COINS,
    buses: world.buses.map(b => publicBus(b, Date.now(), group)) });
  // 季节/节日：GM 临时覆盖（world.env.*Override，undefined=未设）>
  // 环境变量覆盖 > 真实日期（Asia/Shanghai）。非法覆盖值显眼打日志并忽略。
  if (seasonOverride && !SEASONS.includes(seasonOverride)) {
    log(`[maodou] 警告：MAODOU_SEASON_OVERRIDE=${seasonOverride} 不合法，已忽略（合法值 ${SEASONS.join('/')}）`);
    seasonOverride = null;
  }
  if (festivalOverride && festivalOverride !== 'none' &&
      !FESTIVALS.includes(festivalOverride)) {
    log(`[maodou] 警告：MAODOU_FESTIVAL_OVERRIDE=${festivalOverride} 不合法，已忽略（合法值 ${FESTIVALS.join('/')}/none）`);
    festivalOverride = null;
  }
  function currentSeasonFestival(now = Date.now()) {
    const season = world.env.seasonOverride || seasonOverride || seasonAt(now);
    const festOv = world.env.festivalOverride !== undefined
      ? world.env.festivalOverride : festivalOverride;
    if (festOv !== null && festOv !== undefined) {
      if (festOv === 'none') return { season, festival:null, festivalKey:null };
      const { y, m } = shanghaiParts(now);
      const year = festOv === 'new_year' && m === 12 ? y + 1 : y;
      return { season, festival:festOv, festivalKey:festOv + ':' + year };
    }
    const info = festivalInfoAt(now);
    return { season, festival:info ? info.festival : null,
             festivalKey:info ? info.key : null };
  }
  const envSnapshot = () => { const sf = currentSeasonFestival();
    return { serverTime: Date.now(), dayMs,
      dayOffsetMs: world.env.dayOffsetMs, weather: world.env.weather,
      weatherSince: world.env.weatherSince, weatherUntil: world.env.weatherUntil,
      season: sf.season, festival: sf.festival }; };
  let lastSeasonFestival = (() => { const sf = currentSeasonFestival();
    return sf.season + '|' + (sf.festival || ''); })();
  function checkSeasonFestivalChange(by = 'auto') { // 变化时广播 env（全服）
    const sf = currentSeasonFestival();
    const key = sf.season + '|' + (sf.festival || '');
    if (key === lastSeasonFestival) return false;
    lastSeasonFestival = key;
    broadcast({ type:'env', ...envSnapshot(), by });
    log(`[maodou] 季节/节日切换为 ${sf.season}/${sf.festival || '无节日'}（${by}）`);
    return true;
  }
  const weatherSpan = () => weatherMinMs +
    Math.random() * Math.max(0, weatherMaxMs - weatherMinMs);
  if (!world.env.weatherUntil)
    world.env.weatherUntil = Date.now() + weatherSpan();
  function setWeather(weather, by = 'auto') {
    world.env.weather = weather;
    world.env.weatherSince = Date.now();
    world.env.weatherUntil = Date.now() + weatherSpan();
    broadcast({ type: 'weather', ...envSnapshot(), by });
    log(`[maodou] 天气切换为 ${weather}（${by}）`);
  }
  const resourcesFor = player => world.resourcesByGroup[player.group].map;
  const bikesFor = player => world.bikesByGroup[player.group];
  const conns = new Set();
  function freshQuestState() {
    return { active: { [MAIN_CHAIN[0]]: { acceptedAt: Date.now(), counters: {}, visited: false } },
             done: {}, dailyDone: {}, dailyKey: dailyKeyNow() };
  }
  function freshWishState() { return { active: {}, done: {}, title: null }; }
  /* 钓鱼图鉴：账号 a.fishDex={entries:{sp:{count,bestKg,bestCm,firstAt,lastAt}},
     title:'fishking'|null,completedAt}；集齐 18 种得称号「浍河渔王」。
     访客图鉴只存客户端本地，服务端结果带 entry 供其更新。 */
  function freshFishDex() { return { entries: {}, title: null, completedAt: null }; }
  function ensureFishDex(a) {
    if (!a.fishDex || typeof a.fishDex !== 'object') a.fishDex = freshFishDex();
    const d = a.fishDex;
    if (!d.entries || typeof d.entries !== 'object') d.entries = {};
    for (const k of Object.keys(d.entries)) {
      const e = d.entries[k];
      if (!FISH_BY_ID.has(k) || !e || typeof e !== 'object') { delete d.entries[k]; continue; }
      e.count = Number.isInteger(e.count) && e.count > 0 ? e.count : 0;
      e.bestKg = finite(e.bestKg) && e.bestKg > 0 ? e.bestKg : 0;
      e.bestCm = finite(e.bestCm) && e.bestCm > 0 ? e.bestCm : 0;
      e.firstAt = finite(e.firstAt) ? e.firstAt : null;
      e.lastAt = finite(e.lastAt) ? e.lastAt : null;
      if (!e.count) delete d.entries[k];
    }
    if (Object.keys(d.entries).length >= FISH_SPECIES.length) {
      if (d.title !== 'fishking') { d.title = 'fishking';
        if (!finite(d.completedAt)) d.completedAt = Date.now(); }
    } else { d.title = null; d.completedAt = null; }
    return d;
  }
  function fishDexMsg(player) {
    const a = accountOf(player);
    return { type:'fish_dex_state', fishDex: a ? ensureFishDex(a) : null,
      dexTotal: FISH_SPECIES.length };
  }
  function titlesOfAccount(a) {
    if (!a) return [];
    const out = [];
    if (ensureWishes(a).title === 'ferryman') out.push('ferryman');
    if (ensureFishDex(a).title === 'fishking') out.push('fishking');
    return out;
  }
  function refreshPlayerTitles(player, announce = false) {
    const a = accountOf(player);
    player.titles = a ? titlesOfAccount(a) : (player.titles || []);
    player.title = player.titles.length ? player.titles[player.titles.length - 1] : null;
    if (announce) broadcast({ type:'player_title', id:player.id,
      title:player.title, titles:[...player.titles] }, player.id);
    return player.titles;
  }
  /* 节日任务：每账号每节日一次，节内烹饪任一节日食谱完成 -> ready，
     领取 +50 豆币 -> claimed。账号 festivalTasks 按 'festival:年份' 键
     持久化（跨年新键自动重置）。访客 state=available 但领取显眼拒绝。 */
  function ensureFestivalTasks(a) {
    if (!a.festivalTasks || typeof a.festivalTasks !== 'object')
      a.festivalTasks = {};
    for (const [k, v] of Object.entries(a.festivalTasks)) {
      if (!/^(new_year|spring_festival|dragon_boat|mid_autumn):\d{4}$/.test(k) ||
          !v || (v.state !== 'ready' && v.state !== 'claimed'))
        delete a.festivalTasks[k];
    }
    return a.festivalTasks;
  }
  function festivalTaskFor(player, now = Date.now()) {
    const sf = currentSeasonFestival(now);
    if (!sf.festival)
      return { festival:null, state:'none', reward:FESTIVAL_TASK_REWARD };
    const a = accountOf(player);
    let state = 'available';
    if (a) {
      const entry = ensureFestivalTasks(a)[sf.festivalKey];
      if (entry) state = entry.state; // ready | claimed
    }
    return { festival:sf.festival, state, reward:FESTIVAL_TASK_REWARD };
  }
  function festivalTaskOnCookDone(player, recipeId) {
    const def = COOK_RECIPES[recipeId];
    if (!def || !def.festival) return;
    const sf = currentSeasonFestival();
    if (sf.festival !== def.festival) return; // 完成时已不在该节日不记
    const a = accountOf(player); if (!a) return; // 访客不记任务
    const tasks = ensureFestivalTasks(a);
    if (!tasks[sf.festivalKey]) {
      tasks[sf.festivalKey] = { state:'ready', cookedAt:Date.now() };
      saveData();
    }
  }
  function handleFestivalClaim(player) {
    const fail = reason => player.conn.send(
      { type:'festival_claim_result', ok:false, reason,
        festivalTask:festivalTaskFor(player) });
    const a = accountOf(player);
    if (!a) return fail('need_account'); // 访客不可领，显眼拒绝
    const sf = currentSeasonFestival();
    if (!sf.festival) return fail('no_festival');
    const tasks = ensureFestivalTasks(a);
    const entry = tasks[sf.festivalKey];
    if (!entry || entry.state !== 'ready')
      return fail(entry && entry.state === 'claimed'
        ? 'already_claimed' : 'not_ready');
    if (player.coins + FESTIVAL_TASK_REWARD > COIN_MAX)
      return fail('coin_overflow');
    entry.state = 'claimed'; entry.claimedAt = Date.now();
    player.coins = roundCoins(player.coins + FESTIVAL_TASK_REWARD);
    logEconomy({ kind:'festival_task', user:player.usernameLower,
      festival:sf.festival, coins:FESTIVAL_TASK_REWARD });
    player.conn.send({ type:'festival_claim_result', ok:true,
      reward:FESTIVAL_TASK_REWARD, coins:player.coins,
      festivalTask:festivalTaskFor(player) });
    pushInventory(player); // 余额同步（inventory.coins）+ 落盘
    saveDataNow();
  }
  function dailyKeyNow(now = Date.now()) {
    return dailyResetMs > 0 ? 'ms:' + Math.floor(now / dailyResetMs) : shanghaiDayKey(now);
  }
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
      for (const l of Object.values(d.listings || {})) {
        if (l && l.status === 'active') world.listings.set(l.id, l);
        const n = parseInt(String(l && l.id).replace(/\D/g, ''), 10);
        if (n >= world.nextListingSeq) world.nextListingSeq = n + 1;
      }
      world.economyLog = Array.isArray(d.economyLog) ? d.economyLog.slice(-500) : [];
      // 五期租约载入：只认已知地块/建造件/网格范围，坏数据丢弃不崩服
      for (const [pid, lease] of Object.entries(d.plots || {})) {
        if (!PLOT_BY_ID.has(pid) || !lease || typeof lease.ownerLower !== 'string') continue;
        const buildings = [];
        for (const b of Array.isArray(lease.buildings) ? lease.buildings : []) {
          if (!b || !BUILD_PIECES[b.type]) continue;
          if (![b.gx,b.gz].every(v=>Number.isInteger(v)&&v>=0&&v<PLOT_GRID)) continue;
          buildings.push({ id:String(b.id||('b'+(world.nextBuildingSeq++))),
            type:b.type, gx:b.gx, gz:b.gz,
            rot:Number.isInteger(b.rot)?((b.rot%4)+4)%4:0,
            level:b.level===1?1:0, by:String(b.by||lease.ownerLower) });
          const bn = parseInt(String(b.id).replace(/\D/g,''),10);
          if (bn >= world.nextBuildingSeq) world.nextBuildingSeq = bn + 1;
        }
        world.plots.set(pid, { ownerLower:lease.ownerLower,
          ownerName:String(lease.ownerName||lease.ownerLower),
          uid:Number.isInteger(lease.uid)?lease.uid:null,
          name:typeof lease.name==='string' && lease.name.trim()
            ? lease.name.trim().slice(0,12) : null, // 地块名（反馈包）

          rentedAt:finite(lease.rentedAt)?lease.rentedAt:Date.now(),
          expiresAt:finite(lease.expiresAt)?lease.expiresAt:0,
          buildings:buildings.slice(0, plotMaxBuildings) });
      }
      if (Number.isInteger(d.nextBuildingSeq) && d.nextBuildingSeq > world.nextBuildingSeq)
        world.nextBuildingSeq = d.nextBuildingSeq;
      if (Number.isInteger(d.nextHouseSeq) && d.nextHouseSeq > world.nextHouseSeq)
        world.nextHouseSeq = d.nextHouseSeq;
      // 种田载入：旧数据无 farm 字段默认空；只认已知地块/作物/格号，坏数据丢弃
      world.farm = {};
      for (const [pid, pf] of Object.entries(d.farm || {})) {
        if (!PLOT_BY_ID.has(pid) || !pf || typeof pf !== 'object') continue;
        const cells = {};
        for (const [idxS, cell] of Object.entries(pf.cells || {})) {
          const idx = Number(idxS);
          if (!Number.isInteger(idx) || idx < 0 || idx >= FARM_CELLS_PER_PLOT) continue;
          if (!cell || (cell.state !== 'tilled' && cell.state !== 'growing')) continue;
          if (cell.state === 'growing' && !FARM_CROPS[cell.crop]) continue;
          cells[idx] = { state: cell.state,
            crop: cell.state === 'growing' ? cell.crop : null,
            progress: cell.state === 'growing'
              ? Math.max(0, Math.min(1, Number(cell.progress) || 0)) : 0,
            wateredUntil: finite(cell.wateredUntil) ? cell.wateredUntil : 0,
            fertilized: !!cell.fertilized,
            plantedAt: finite(cell.plantedAt) ? cell.plantedAt : null };
        }
        if (Object.keys(cells).length) world.farm[pid] = { cells };
      }
      // 养殖载入：旧数据无 ranch 字段默认空；只认已知地块/动物 kind，
      // 坏数据丢弃、每地块截断到上限 6 只，不崩服
      world.ranch = {};
      for (const [pid, pr] of Object.entries(d.ranch || {})) {
        if (!PLOT_BY_ID.has(pid) || !pr || typeof pr !== 'object') continue;
        const animals = {};
        for (const [aid, an] of Object.entries(pr.animals || {})) {
          if (Object.keys(animals).length >= RANCH_MAX_PER_PLOT) break;
          if (!an || typeof an !== 'object' || !RANCH_KINDS[an.kind]) continue;
          if (typeof aid !== 'string' || !aid || aid.length > 64) continue;
          const progress = Math.max(0, Math.min(1, Number(an.progress) || 0));
          animals[aid] = { kind: an.kind, progress,
            fedUntil: finite(an.fedUntil) ? an.fedUntil : 0,
            productReady: progress >= 1 && !!an.productReady,
            nextProductAt: finite(an.nextProductAt) ? an.nextProductAt : 0,
            seed: Number.isInteger(an.seed) ? an.seed : 0 };
          const an2 = parseInt(String(aid).replace(/\D/g, ''), 10);
          if (an2 >= world.nextAnimalSeq) world.nextAnimalSeq = an2 + 1;
        }
        if (Object.keys(animals).length) world.ranch[pid] = { animals };
      }
      if (Number.isInteger(d.nextAnimalSeq) && d.nextAnimalSeq > world.nextAnimalSeq)
        world.nextAnimalSeq = d.nextAnimalSeq;
      world.lastFarmTick = finite(d.lastFarmTick) ? d.lastFarmTick : 0;
      world.gmAudit = Array.isArray(d.gmAudit) ? d.gmAudit.slice(-500) : [];
      // 老账号迁移：补初始豆币一次、补 tools、补数字 uid（按 createdAt，无则用户名顺序）
      let migrated = false;
      for (const a of world.accounts.values()) {
        if (!validCoinBalance(a.coins)) { a.coins = COIN_START; migrated = true; }
        else if (a.coins !== roundCoins(a.coins)) { a.coins = roundCoins(a.coins); migrated = true; }
        if (!a.inventory || typeof a.inventory !== 'object') {
          a.inventory = { wood: 0, fish: {}, ores: {}, tools: {} }; migrated = true;
        }
        if (!a.inventory.fish || typeof a.inventory.fish !== 'object') a.inventory.fish = {};
        { const fish = sanitizeCounts(a.inventory.fish, FISH_SPECIES.map(f => f.id));
          if (JSON.stringify(a.inventory.fish) !== JSON.stringify(fish)) {
            a.inventory.fish = fish; migrated = true; } } // 新物种补 0 键
        if (!a.inventory.ores || typeof a.inventory.ores !== 'object') a.inventory.ores = {};
        { const food = sanitizeCounts(a.inventory.food, FOOD_IDS);
          if (JSON.stringify(a.inventory.food) !== JSON.stringify(food)) {
            a.inventory.food = food; migrated = true; } } // 烹饪：老账号补成品 0 键
        { const farm = sanitizeCounts(a.inventory.farm, FARM_ITEM_IDS);
          if (JSON.stringify(a.inventory.farm) !== JSON.stringify(farm)) {
            a.inventory.farm = farm; migrated = true; } } // 种田：老账号补农物品 0 键
        if (typeof a.renameUsed !== 'boolean') { a.renameUsed = false; migrated = true; } // 体验包：老账号补一次免费改名
        if (!a.quests || typeof a.quests !== 'object') { // 六期：老账号补任务状态并自动接主线第一环
          a.quests = freshQuestState(); migrated = true; }
        if (!a.wishes || typeof a.wishes !== 'object') { // 心愿v1：老账号补心愿状态
          a.wishes = freshWishState(); migrated = true; }
        if (!a.fishDex || typeof a.fishDex !== 'object') { // 钓鱼图鉴：老账号补空图鉴
          a.fishDex = freshFishDex(); migrated = true; } else ensureFishDex(a);
        if (!a.festivalTasks || typeof a.festivalTasks !== 'object') {
          a.festivalTasks = {}; migrated = true; } // 节日任务：老账号补空表
        else ensureFestivalTasks(a);
        // 反馈包：老账号补绑定字段与房屋模型包
        if (a.email === undefined) { a.email = null; migrated = true; }
        if (a.phone === undefined) { a.phone = null; migrated = true; }
        if (!Array.isArray(a.houseModels)) { a.houseModels = []; migrated = true; }
        else ensureHouseModels(a);
        for (const hm of a.houseModels) {
          const hn = parseInt(String(hm.id).replace(/\D/g, ''), 10);
          if (hn >= world.nextHouseSeq) world.nextHouseSeq = hn + 1;
        }
        const tools = sanitizeTools(a.inventory.tools);
        if (JSON.stringify(a.inventory.tools) !== JSON.stringify(tools)) {
          a.inventory.tools = tools; migrated = true;
        }
        // 钓鱼四法：老账号补 gear 结构 + 发简易台钓竿一次（兼容旧钓鱼）
        const gear = sanitizeGear(a.inventory.gear);
        if (!a.gearGranted) {
          if (!gear.platform_rod.length) gear.platform_rod = [TOOL_DURABILITY];
          a.gearGranted = true; migrated = true;
        }
        if (JSON.stringify(a.inventory.gear) !== JSON.stringify(gear)) {
          a.inventory.gear = gear; migrated = true;
        }
      }
      // uid 迁移（一次性）：无 uidScheme 标记=旧方案（10001 起），按 createdAt
      // （无则用户名）给现有账号重编号 1,2,3...；好友/队伍/地块/交易按
      // usernameLower 关联、account.id 独立，改 uid 不丢关系。已有标记时
      // 只补缺失/重复 uid（从 nextUid 起，>=1），不重排已有号码。
      const byCreated = (a, b) => {
        const ca = finite(a.createdAt) ? a.createdAt : Infinity;
        const cb = finite(b.createdAt) ? b.createdAt : Infinity;
        return ca - cb ||
          String(a.username || '').toLowerCase().localeCompare(String(b.username || '').toLowerCase());
      };
      if (d.uidScheme !== UID_SCHEME) {
        const ordered = [...world.accounts.values()].sort(byCreated);
        ordered.forEach((a, i) => { a.uid = i + 1; });
        world.nextUid = ordered.length + 1;
        world.uidScheme = UID_SCHEME;
        migrated = true;
        log(`[maodou] uid 迁移：${ordered.length} 个账号重编号为 0001 起（旧号搜索兼容）`);
      } else {
        world.uidScheme = UID_SCHEME;
        let maxUid = 0;
        const seenUid = new Set(), missingUid = [];
        for (const a of world.accounts.values()) {
          if (Number.isInteger(a.uid) && a.uid >= 1 && !seenUid.has(a.uid)) {
            seenUid.add(a.uid); if (a.uid > maxUid) maxUid = a.uid;
          } else missingUid.push(a);
        }
        let nextUid = Number.isInteger(d.nextUid) && d.nextUid >= 1 ? d.nextUid : 1;
        nextUid = Math.max(nextUid, maxUid + 1);
        missingUid.sort(byCreated);
        for (const a of missingUid) { a.uid = nextUid++; migrated = true; }
        world.nextUid = nextUid;
      }
      // 地块 lease.uid 是展示副本，同步到账号当前 uid（主人账号不存在则清掉）
      for (const lease of world.plots.values()) {
        const owner = world.accounts.get(lease.ownerLower);
        const uid = owner ? owner.uid : null;
        if (lease.uid !== uid) { lease.uid = uid; migrated = true; }
      }
      if (migrated) saveDataNow();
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
        reports: world.reports.slice(-500),
        listings: Object.fromEntries(world.listings),
        economyLog: world.economyLog.slice(-500),
        nextUid: world.nextUid,
        uidScheme: world.uidScheme,
        plots: Object.fromEntries(world.plots),
        farm: world.farm, lastFarmTick: world.lastFarmTick,
        ranch: world.ranch, nextAnimalSeq: world.nextAnimalSeq,
        nextBuildingSeq: world.nextBuildingSeq,
        nextHouseSeq: world.nextHouseSeq,
        gmAudit: world.gmAudit.slice(-500) };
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
  // 种田离线补算：服务器重启后按 lastFarmTick 补算停机时长（天气用当前天气近似，
  // 雨/浇水倍率按补算时点状态估算，明示为近似；progress 封顶 1 不会溢出）
  if (world.lastFarmTick > 0 && Date.now() > world.lastFarmTick) {
    const offlineMs = Date.now() - world.lastFarmTick;
    const farmChanged = farmAdvance(offlineMs, Date.now());
    const ranchChanged = ranchAdvance(offlineMs, Date.now()); // 养殖共用同一 tick 补算
    if (farmChanged || ranchChanged) saveDataNow();
    log(`[maodou] 种田/养殖离线补算 ${Math.round(offlineMs/1000)} 秒（当前天气近似）`);
  }
  world.lastFarmTick = Date.now();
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
    a.coins = roundCoins(player.coins);
    a.position = { x: Math.round(player.x * 10) / 10, z: Math.round(player.z * 10) / 10,
                   heading: player.heading };
    a.cooking = player.cooking || null; // 烹饪进度/buff 随账号持久化
    a.buff = publicBuff(player.buff);
    a.lastSeenAt = Date.now();
    saveData();
  }
  function friendStateFor(a) {
    const brief = un => {
      const acc = world.accounts.get(un);
      const on = onlineByUsername.get(un);
      return { username: acc ? acc.username : un, uid: acc ? (acc.uid ?? null) : null,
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
        return { username: acc ? acc.username : un, uid: acc ? (acc.uid ?? null) : null,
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
    if (!a) return { account: null, isGM: false, friends: [], requestsIn: [], team: null };
    const fs2 = friendStateFor(a);
    const team = a.teamId ? world.teams.get(a.teamId) : null;
    const isGM = isGMUsername(a.username);
    return { account: { id: a.id, uid: a.uid ?? null, username: a.username,
        displayName: a.displayName, renameUsed: !!a.renameUsed, isGM,
        email: a.email ?? null, phone: a.phone ?? null }, isGM, // 绑定信息仅本人可见
      friends: fs2.friends, requestsIn: fs2.requestsIn,
      team: team ? teamStateFor(team).team : null };
  }

  function broadcast(obj, exceptId = null, group = null) {
    // 访客与注册账号同一房间：广播不按身份过滤（group 参数保留兼容调用点）
    // 全服广播只用于低频/全局事件：世界聊天、公告、天气、身份变更、公交报站。
    for (const p of world.players.values())
      if (p.id !== exceptId) p.conn.send(obj);
  }
  /* AOI 空间广播：候选先走 chunk 索引（同+邻接 3×3），再按 300m 半径过滤 */
  function broadcastAoi(obj, x, z, exceptId = null) {
    const { cx, cz } = chunkOf(x, z);
    for (let ix = cx - 1; ix <= cx + 1; ix++)
      for (let iz = cz - 1; iz <= cz + 1; iz++) {
        const set = world.chunkIndex.get(ix + ',' + iz);
        if (!set) continue;
        for (const id of set) {
          if (id === exceptId) continue;
          const p = world.players.get(id);
          if (p && Math.hypot(p.x - x, p.z - z) <= AOI_RADIUS) p.conn.send(obj);
        }
      }
  }
  function indexPlayer(p) {
    const { cx, cz } = chunkOf(p.x, p.z);
    p.chunkKey = cx + ',' + cz;
    if (!world.chunkIndex.has(p.chunkKey)) world.chunkIndex.set(p.chunkKey, new Set());
    world.chunkIndex.get(p.chunkKey).add(p.id);
  }
  function reindexPlayer(p) {
    const { cx, cz } = chunkOf(p.x, p.z);
    const key = cx + ',' + cz;
    if (key === p.chunkKey) return;
    const old = world.chunkIndex.get(p.chunkKey);
    if (old) { old.delete(p.id); if (!old.size) world.chunkIndex.delete(p.chunkKey); }
    indexPlayer(p);
  }
  function unindexPlayer(p) {
    const set = world.chunkIndex.get(p.chunkKey);
    if (set) { set.delete(p.id); if (!set.size) world.chunkIndex.delete(p.chunkKey); }
  }

  // 资源清单采纳：按类型分组，先到者为准；某类型尚未采纳时后续客户端可补采
  // （一期旧客户端只上报 tree，二期客户端补 fish/ore，不用重启服务端）。
  // 返回本次是否采纳了 tree（welcome.treeManifestAdopted 一期语义不变）。
  function adoptManifest(list, group = 'guest') {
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
    const holder = world.resourcesByGroup[group];
    if (!holder.map) holder.map = new Map();
    const resources = holder.map;
    const adoptedTypes = holder.adopted;
    let adoptedTree = false;
    for (const type of Object.keys(byType)) {
      if (!byType[type].length || adoptedTypes.has(type)) continue;
      const seen = new Set();
      for (const r of byType[type]) {
        if (seen.has(r.id) || resources.has(r.id)) return adoptedTree;
        seen.add(r.id);
      }
      for (const r of byType[type]) {
        const max = type === 'tree' ? TREE_HP : type === 'fish' ? FISH_STOCK : ORE_HP[r.kind];
        resources.set(r.id, { id: r.id, type, kind: r.kind || null, x: r.x, z: r.z,
          remaining: max, maxRemaining: max, respawn_at: null });
      }
      adoptedTypes.add(type);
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
    const isGM = isGMUsername(a.username);
    conn.send({ type: 'auth_ok', ...issueToken(a), isGM,
      account: { id: a.id, uid: a.uid ?? null, username: a.username,
        displayName: a.displayName, renameUsed: !!a.renameUsed, isGM,
        email: a.email ?? null, phone: a.phone ?? null, // 绑定信息仅本人可见
        inventory: { ...a.inventory, farm: sanitizeCounts(a.inventory && a.inventory.farm, FARM_ITEM_IDS),
          food: sanitizeCounts(a.inventory && a.inventory.food, FOOD_IDS),
          tools: sanitizeTools(a.inventory && a.inventory.tools),
          gear: sanitizeGear(a.inventory && a.inventory.gear),
          coins: roundCoins(a.coins) }, coins: roundCoins(a.coins),
        position: a.position }, ...extra });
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
    // 反馈包：auth 错误具体化（按用户要求明示区分账号不存在/密码错，
    // 取舍是可被枚举用户名，靠 AUTH_MAX_FAILS 限速兜底）
    if (password.length < 6 || password.length > 64) return fail('bad_password_format');
    const un = username.toLowerCase();
    if (msg.type === 'auth_register') {
      if (world.accounts.has(un)) return fail('username_taken');
      const { salt, hash } = await scryptHash(password);
      if (world.accounts.has(un)) return fail('username_taken'); // 并发注册竞态
      const a = { id: 'u' + (world.nextAccountSeq++), uid: world.nextUid++, username,
        displayName: String(msg.displayName || username).slice(0, 12) || username,
        salt, hash, createdAt: Date.now(), lastSeenAt: Date.now(),
        inventory: { wood: 0, fish: sanitizeCounts(null, FISH_SPECIES.map(f => f.id)),
                     ores: sanitizeCounts(null, Object.keys(ORE_HP)), tools: {},
                     farm: sanitizeCounts(null, FARM_ITEM_IDS),
                     food: sanitizeCounts(null, FOOD_IDS),
                     gear: starterGear() }, // 新手简易台钓竿
        gearGranted: true,
        position: { x: 0, z: 0, heading: Math.PI },
        friends: [], friendRequestsIn: [], teamId: null, sessions: [], bannedUntil: 0,
        renameUsed: false, // 每账号一次免费改名（新老账号一致）
        quests: freshQuestState(), // 六期：自动接主线第一环
        wishes: freshWishState(), // 心愿v1
        fishDex: freshFishDex(), // 钓鱼图鉴
        festivalTasks: {}, // 节日任务（festival:年份 -> ready/claimed）
        email: null, phone: null, // 反馈包：账号绑定（注册时为空）
        houseModels: [], // 反馈包：打包房屋模型包
        coins: COIN_START };
      world.accounts.set(un, a);
      saveDataNow();
      conn.pendingAccount = a;
      log(`[maodou] 新账号注册 ${a.id}「${username}」`);
      return authOk(conn, a, { registered: true });
    }
    // auth_login
    const a = world.accounts.get(un);
    if (!a) { await scryptVerify(password, '0'.repeat(32), '0'.repeat(128)); return fail('user_not_found'); }
    if (!(await scryptVerify(password, a.salt, a.hash))) return fail('bad_password');
    if (a.bannedUntil && a.bannedUntil > Date.now())
      return conn.send({ type: 'auth_error', reason: 'banned', bannedUntil: a.bannedUntil });
    conn.pendingAccount = a;
    return authOk(conn, a);
  }

  /* ---- 反馈包：账号绑定邮箱/手机 + 改密码（在线账号玩家专属） ----
     绑定值全服唯一（邮箱大小写不敏感、手机归一化为 11 位）；
     改密成功后全部旧 session 失效，给当前连接发新 token。
     密码只进 scrypt，日志/审计永不记录密码。 */
  function invalidatePending(account, exceptConn = null) {
    for (const c of conns)
      if (c !== exceptConn && c.pendingAccount === account) c.pendingAccount = null;
  }
  async function handleAccount(player, msg) {
    const action = msg.type === 'account_bind' ? 'bind' : 'change_password';
    const reject = reason => player.conn.send(
      { type: 'account_rejected', action, reason });
    const a = accountOf(player);
    if (!a) return reject('need_account');
    if (msg.type === 'account_bind') {
      const kind = msg.kind;
      if (kind !== 'email' && kind !== 'phone') return reject('bad_format');
      let value = String(msg.value || '').trim();
      if (kind === 'email') {
        if (value.length > 254 || !/^[^\s@]+@[^\s@]+\.[^\s@]{2,}$/.test(value))
          return reject('bad_format');
      } else {
        value = value.replace(/[\s-]/g, '');
        if (value.startsWith('+86')) value = value.slice(3);
        else if (value.startsWith('86') && value.length === 13) value = value.slice(2);
        if (!/^1[3-9]\d{9}$/.test(value)) return reject('bad_format');
      }
      const norm = v => kind === 'email' ? String(v || '').toLowerCase() : String(v || '');
      if (a[kind] && norm(a[kind]) === norm(value)) return reject('same_value');
      for (const other of world.accounts.values()) {
        if (other === a) continue;
        if (other[kind] && norm(other[kind]) === norm(value))
          return reject('bind_taken');
      }
      a[kind] = value;
      saveDataNow();
      log(`[maodou] 账号 ${a.id} 绑定 ${kind}`);
      return player.conn.send({ type: 'account_result', action: 'bind',
        kind, value, email: a.email ?? null, phone: a.phone ?? null });
    }
    // account_change_password
    const oldPassword = String(msg.oldPassword || '');
    const newPassword = String(msg.newPassword || '');
    if (!(await scryptVerify(oldPassword, a.salt, a.hash)))
      return reject('bad_old_password');
    if (newPassword.length < 6 || newPassword.length > 64)
      return reject('bad_password_format');
    const { salt, hash } = await scryptHash(newPassword);
    a.salt = salt; a.hash = hash;
    a.sessions = []; // 全部旧 token 失效（含当前连接旧 token）
    invalidatePending(a, player.conn);
    const issued = issueToken(a); // 当前连接换发新 token
    saveDataNow();
    log(`[maodou] 账号 ${a.id} 修改密码，旧 session 已全部失效`);
    return player.conn.send({ type: 'account_result',
      action: 'change_password', ...issued });
  }


  /* ---- 一次性测试预置（2027-01-02，用户选 A；验收后删此段） ----
     背景：GM 后台只有 gm_grant（发币/物品）与 gm_clear_plot（清建筑），
     没有发地块/成年动物的指令，且 GM 身份=MAODOUA 账号密码、无单独
     GM 密码。等效路：EdamameTester 下次登录 hello 时服务端一次性预置
     汤圆材料+地块+成年鸡，节日任务保持未领；account.preset20270102
     落盘标记防重复，材料用补足到下限（重试不刷）。全程写 gmAudit+日志，
     失败（无空地/圈舍满）显眼 log 且不置标记、下次登录重试。 */
  function applyTestPreset20270102(player, account) {
    if (!account || player.usernameLower !== 'edamametester') return null;
    if (account.preset20270102) return null;
    expirePlots();
    // 汤圆材料 wheat1+egg1，补足到 3 份；cabbage 3 份作喂食料
    for (const [item, floor] of [['wheat',3],['egg',3],['cabbage',3]])
      if ((player.farm[item] | 0) < floor) player.farm[item] = floor;
    // 地块：已有则保留，否则第一块空地免租金租 7 天（GM 预置等效）
    let plotId = myPlotId(player.usernameLower);
    if (!plotId) {
      const free = PLOTS.find(pl => !world.plots.has(pl.id));
      if (!free) {
        log('[maodou] 预置失败：无空地块，EdamameTester 下次登录重试');
        persistPlayer(player); saveDataNow();
        return { ok:false, reason:'no_free_plot' };
      }
      world.plots.set(free.id, { ownerLower:player.usernameLower,
        ownerName:account.displayName, uid:account.uid ?? null, name:null,
        rentedAt:Date.now(), expiresAt:Date.now() + plotRentMs, buildings:[] });
      plotId = free.id;
      broadcast({ type:'plot_update', action:'rent', plot:publicPlot(free),
        by:player.usernameLower });
    }
    // 成年动物：该地块已有成年则保留，否则放一只成年鸡（可收蛋/可出售验 too_far_shop）
    if (!world.ranch[plotId]) world.ranch[plotId] = { animals:{} };
    const animals = world.ranch[plotId].animals;
    let adultId = Object.keys(animals).find(id =>
      RANCH_KINDS[animals[id].kind] && (animals[id].progress || 0) >= 1) || null;
    if (!adultId) {
      if (Object.keys(animals).length >= RANCH_MAX_PER_PLOT) {
        log(`[maodou] 预置失败：${plotId} 圈舍已满且无成年动物，下次登录重试`);
        persistPlayer(player); saveDataNow();
        return { ok:false, reason:'ranch_full_no_adult', plotId };
      }
      const seq = world.nextAnimalSeq++;
      adultId = 'a' + seq;
      animals[adultId] = { kind:'chicken', progress:1, fedUntil:0,
        productReady:true, nextProductAt:0,
        seed:(seq * 1103515245 + 12345) & 0x7fffffff };
      broadcastRanch();
    }
    // 节日任务保持未领：已领则清掉本届记录（ready 保留，可直接领）
    const tasks = ensureFestivalTasks(account);
    let festivalReset = false;
    if (tasks['new_year:2027'] && tasks['new_year:2027'].state === 'claimed') {
      delete tasks['new_year:2027']; festivalReset = true;
    }
    account.preset20270102 = { at:Date.now(), plotId, adultId, festivalReset };
    world.gmAudit.push({ ts:Date.now(), gm:'preset-20270102', action:'grant',
      target:account.username,
      detail:`wheat/egg/cabbage>=3 plot=${plotId} adult=${adultId} festivalReset=${festivalReset}` });
    if (world.gmAudit.length > 500)
      world.gmAudit.splice(0, world.gmAudit.length - 500);
    persistPlayer(player); saveDataNow();
    log(`[maodou] 测试预置完成 EdamameTester plot=${plotId} adult=${adultId} festivalReset=${festivalReset}`);
    return { ok:true, plotId, adultId, festivalReset,
      festivalTask:festivalTaskFor(player) };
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
      uid: account ? (account.uid ?? null) : null, // 访客 uid=null
      tools: sanitizeTools(inv0 ? inv0.tools : null), // 访客工具只记账不云存
      gear: account ? sanitizeGear(inv0 && inv0.gear) : starterGear(), // 访客发简易台钓竿（会话内）
      lastNetCastAt: 0,
      name,
      username: account ? account.username : null,
      usernameLower: account ? account.username.toLowerCase() : null,
      teamId: account ? (account.teamId || null) : null,
      group: account ? 'account' : 'guest', // 身份标记（同房间互可见，仅功能权限不同）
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
      farm: sanitizeCounts(inv0 ? inv0.farm : msg.farm, FARM_ITEM_IDS),
      food: sanitizeCounts(inv0 ? inv0.food : msg.food, FOOD_IDS),
      cooking: null, // {recipeId,startedAt,finishAt} 单锅（账号恢复见下）
      buff: account ? publicBuff(account.buff) : null,
      coins: account ? roundCoins(account.coins) : 0, // 豆币只认服务端账号，访客无钱包
      title: null, titles: account ? titlesOfAccount(account) : [], // 称号（送行人/浍河渔王）
      chatTokens: CHAT_BURST, chatRefillAt: Date.now(),
      fishing: null,      // {spotId, biteAt, windowEnd}
      lastChopAt: 0,
      lastMineAt: 0,
      lastCastAt: 0,
      lastMoveAt: Date.now(),
      conn,
    };
    player.title = player.titles.length ? player.titles[player.titles.length - 1] : null;
    const testPreset = applyTestPreset20270102(player, account); // 一次性预置，见上
    // 烹饪恢复：账号未完成的一锅继续计时；离线期间已到时则直接入包
    let cookDoneOffline = null;
    if (account && account.cooking && COOK_RECIPES[account.cooking.recipeId] &&
        finite(account.cooking.finishAt)) {
      if (account.cooking.finishAt <= Date.now()) {
        player.food[account.cooking.recipeId] =
          Math.min(ITEM_MAX, (player.food[account.cooking.recipeId] | 0) + 1);
        cookDoneOffline = account.cooking.recipeId;
        account.cooking = null;
      } else player.cooking = { recipeId: account.cooking.recipeId,
        startedAt: account.cooking.startedAt || Date.now(),
        finishAt: account.cooking.finishAt };
    }
    conn.player = player;
    world.players.set(player.id, player);
    indexPlayer(player);
    if (player.usernameLower) onlineByUsername.set(player.usernameLower, player);
    const adopted = adoptManifest(msg.resources, player.group);
    const groupResources = resourcesFor(player);
    const all = groupResources ? [...groupResources.values()] : [];
    conn.send({
      type: 'welcome', playerId: player.id, serverTime: Date.now(), wood: player.wood,
      // 扩图分片（旧客户端忽略）：AOI 参数+本人 chunk+全服在线数
      aoi: { chunkSize: CHUNK_SIZE, radius: AOI_RADIUS,
             chunk: chunkCodeAt(player.x, player.z), online: world.players.size },
      inventory: publicInventory(player),
      treeManifestAdopted: adopted,
      players: [...world.players.values()]
        .filter(p => p.id !== player.id).map(publicPlayer),
      trees: all.filter(r => r.type === 'tree').map(publicResource), // 一期兼容
      resources: all.map(publicResource),
      bikes: [...bikesFor(player).values()].map(publicBike),
      // 公交：旧客户端忽略未知字段；新客户端凭 busEpoch+serverTime 本地推算位置
      busEpoch: world.busEpoch, fareCoins: BUS_FARE_COINS,
      busStops: BUS_STOPS.map(([id, key, x, z]) => ({ id, key, x, z })),
      buses: world.buses.map(b => publicBus(b, Date.now(), player.group)),
      // 三期社交快照（旧客户端忽略）：账号/好友/队伍；访客 account=null
      social: socialSnapshot(player),
      isGM: account ? isGMUsername(account.username) : false,
      // 四期经济快照（旧客户端忽略）：豆币/收购价/收购站/手续费
      economy: { coins: player.coins, prices: SELL_PRICES, shop: SHOP,
        buyPrices: FARM_BUY_PRICES, // 种子/肥料/幼崽买入价（收购站只卖不回收）
        feeRate: MARKET_FEE_RATE, coinStart: COIN_START },
      farm: farmSnapshot(), // 种田全量田格（所有地块可见，旧客户端忽略）
      farmCrops: Object.fromEntries(FARM_CROP_IDS.map(c => [c,
        { seed:FARM_CROPS[c].seed, product:FARM_CROPS[c].product,
          seedPrice:FARM_CROPS[c].seedPrice, sellPrice:FARM_CROPS[c].sellPrice,
          growMs:FARM_CROPS[c].growMs }])),
      ranch: ranchSnapshot(), // 养殖全量动物（所有地块可见，旧客户端忽略）
      ranchKinds: Object.fromEntries(RANCH_KIND_IDS.map(k => [k,
        { young:RANCH_KINDS[k].young, product:RANCH_KINDS[k].product,
          youngPrice:RANCH_KINDS[k].youngPrice, adultPrice:RANCH_KINDS[k].adultPrice,
          growMs:RANCH_KINDS[k].growMs, productMs:RANCH_KINDS[k].productMs,
          productPrice:RANCH_KINDS[k].productPrice }])),
      ranchMaxPerPlot: RANCH_MAX_PER_PLOT, ranchFeedMs: RANCH_FEED_MS,
      ranchFeedItems: [...RANCH_FEED_ITEMS],
      workbench: WORKBENCH, recipes: RECIPES,
      // 烹饪快照（旧客户端忽略）：食谱图鉴（含四语名）/灶台/进行中/buff
      cookRecipes: COOK_RECIPES, cookStation: COOK_STATION,
      campfireCookRange: CAMPFIRE_COOK_RANGE,
      cooking: player.cooking, buff: publicBuff(player.buff),
      // 季节节日：当前季节作物倍率 + 节日任务状态（旧客户端忽略）
      seasonCropFactors: seasonCropFactors(currentSeasonFestival().season),
      festivalTask: festivalTaskFor(player),
      testPreset,
      land: (expirePlots(), landSnapshot(account)), // 五期地块快照+本人房屋模型包（旧客户端忽略）
      npcs: NPCS, // 六期 NPC 清单（巡逻确定性函数，客户端同公式推算）
      env: envSnapshot(), // 七期昼夜/天气（旧客户端忽略）
      quests: account ? questStateMsg(player).quests : null, // 任务状态（访客 null）
      wishNpcs: WISH_NPCS, // 心愿 NPC 清单（访客可看）
      wishes: account ? wishStateMsg(player).wishes : null, // 心愿状态（访客 null）
      fishDex: account ? ensureFishDex(account) : null, // 钓鱼图鉴（访客本地）
      dexTotal: FISH_SPECIES.length,
      x: player.x, z: player.z, heading: player.heading, // 账号玩家以服务端位置为准
    });
    if (account) { // 通知好友/队友我上线了
      for (const un of account.friends || []) pushFriendState(un);
      if (player.teamId) pushTeamState(world.teams.get(player.teamId));
    }
    if (cookDoneOffline) { // 离线期间烹饪完成：welcome 后补推完成+背包
      festivalTaskOnCookDone(player, cookDoneOffline);
      conn.send({ type: 'cook_done', recipeId: cookDoneOffline,
        item: cookDoneOffline, qty: 1, offline: true,
        festivalTask: festivalTaskFor(player) });
      conn.send({ type: 'inventory', ...publicInventory(player) });
      persistPlayer(player);
    }
    broadcast({ type: 'player_join', player: publicPlayer(player),
      online: world.players.size }, player.id);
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
    if (step > MAX_SPEED * buffMul(player, 'speed') * dt + 2) { // 移速 buff 同步放宽
      // 疑似瞬移：拉回服务端位置
      player.conn.send({ type: 'teleport', x: player.x, z: player.z, heading: player.heading });
      player.lastMoveAt = now;
      return;
    }
    player.x = nx; player.z = nz;
    reindexPlayer(player);
    if (player.fishing && resourcesFor(player)) {
      const spot = resourcesFor(player).get(player.fishing.spotId);
      if (!spot || Math.hypot(player.x - spot.x, player.z - spot.z) > FISH_RANGE + 3)
        player.fishing = null; // 走远了，竿自动收回
    }
    if (finite(msg.heading)) player.heading = msg.heading;
    player.lastMoveAt = now;
    if (player.bikeId) {
      const b = bikesFor(player).get(player.bikeId);
      if (b) { b.x = nx; b.z = nz; b.heading = player.heading; }
    }
    questOnMove(player); // 六期：visit/talk 到达判距
    wishOnMove(player); // 心愿：visit/talk 步骤到达自动推进
    dirtyMoves.set(player.id, {
      type: 'player_move', id: player.id, uid: player.uid ?? null,
      x: player.x, z: player.z, tools: toolsSummary(player),
      heading: player.heading, bikeId: player.bikeId, busId: player.busId || null,
      group: player.group, chunk: chunkCodeAt(player.x, player.z),
    });
  }

  function handleChop(player, msg) {
    const reject = (reason, t) => player.conn.send({
      ...(t ? publicResource(t) : {}),
      type: 'chop_rejected', resource_id: msg.resource_id, reason,
    });
    if (!resourcesFor(player)) return reject('no_trees');
    const t = resourcesFor(player).get(msg.resource_id);
    if (!t || t.type !== 'tree') return reject('unknown_tree');
    if (player.busId) return reject('on_bus', t);
    const now = Date.now();
    if (now - player.lastChopAt < CHOP_COOLDOWN_MS / buffMul(player, 'gather')) return reject('cooldown', t);
    if (t.respawn_at || t.remaining <= 0) return reject('tree_gone', t);
    if (Math.hypot(player.x - t.x, player.z - t.z) > CHOP_RANGE) return reject('too_far', t);
    player.lastChopAt = now;
    const hasAxe = player.tools.stone_axe > 0; // 石斧伤害 2（3 斧 -> 2 斧倒）
    if (hasAxe) player.tools.stone_axe -= 1;
    t.remaining = Math.max(0, t.remaining - (hasAxe ? 2 : 1));
    let felled = false;
    if (t.remaining <= 0) {
      t.remaining = 0;
      t.respawn_at = now + TREE_RESPAWN_MS;
      felled = true;
      player.wood += 1;
    }
    if (felled || hasAxe) {
      player.conn.send({ type: 'inventory', ...publicInventory(player) });
      persistPlayer(player);
    }
    if (hasAxe && player.tools.stone_axe === 0)
      broadcast({ type: 'player_tools', id: player.id, tools: toolsSummary(player) });
    broadcastAoi({ ...publicResource(t), type: 'resource', by: player.id, felled,
      chunk: chunkCodeAt(t.x, t.z) }, t.x, t.z);
  }

  /* ---- 钓鱼：抛竿→服务端定咬钩时机→窗口内提竿（完美判定）→挣扎小游戏
     →服务端随机鱼种/重量/长度→图鉴记账。提竿时机服务端校验带延迟宽容；
     挣扎进度/张力服务端模拟，客户端只上报按住/松开（fish_pull）。 ---- */
  function handleFishCast(player, msg) {
    const reject = (reason, r, extra = {}) => player.conn.send({
      ...(r ? publicResource(r) : {}),
      type: 'fish_rejected', resource_id: msg.resource_id, reason, ...extra,
    });
    if (!resourcesFor(player)) return reject('no_spots');
    const spot = resourcesFor(player).get(msg.resource_id);
    if (!spot || spot.type !== 'fish') return reject('unknown_spot');
    if (player.busId) return reject('on_bus', spot);
    const method = msg.method === undefined ? 'platform' : String(msg.method);
    const mp = FISH_METHODS[method];
    if (!mp) return reject('bad_method', spot);
    const gear = bestGear(player, method); // 服务端校验渔具持有（精良优先）
    if (!gear) return reject('no_gear', spot, { method });
    const now = Date.now();
    if (player.fishing) return reject('already_fishing', spot);
    if (now - player.lastCastAt < CAST_COOLDOWN_MS) return reject('cooldown', spot);
    if (method === 'net' && now - (player.lastNetCastAt || 0) < netCooldownMs)
      return reject('net_cooldown', spot,
        { method, retryAfterMs: netCooldownMs - (now - player.lastNetCastAt) });
    if (spot.respawn_at || spot.remaining <= 0) return reject('spot_empty', spot);
    if (Math.hypot(player.x - spot.x, player.z - spot.z) > FISH_RANGE) return reject('too_far', spot);
    player.lastCastAt = now;
    if (method === 'net') player.lastNetCastAt = now;
    const worn = wearGear(player, gear.toolId, mp.wear); // 每竿扣耐久，耗尽损坏
    const windowMs = mp.windowMs;
    const perfectMs = mp.perfectMs + (gear.tier === 'fine' ? 100 : 0);
    const base = { spotId: spot.id, method, toolId: gear.toolId, tier: gear.tier,
      windowMs, perfectMs, biteSent: false, perfect: false };
    const extra = {};
    if (method === 'lure') { // 路亚：节奏收线，命中 3 拍才咬钩
      const beats = [];
      for (let i = 1; i <= LURE_BEATS; i++) beats.push(now + lureBeatMs * i);
      player.fishing = { ...base, phase: 'lure', beats, beatIdx: 0, hits: 0,
        deadline: beats[beats.length - 1] + LURE_BEAT_WINDOW_MS + 400 };
      extra.beatsInMs = beats.map(t => t - now);
      extra.beatWindowMs = LURE_BEAT_WINDOW_MS;
      extra.hitsNeeded = LURE_HITS_NEEDED;
    } else if (method === 'net') { // 撒网：最佳时机判定（无挣扎，一网多鱼）
      player.fishing = { ...base, phase: 'net_aim', idealAt: now + netIdealMs,
        deadline: now + netIdealMs + 1800 };
      extra.idealInMs = netIdealMs;
    } else { // 台钓/长钓：等咬钩（长钓咬钩慢、雨天更快）
      const biteIn = (fishBiteMinMs + Math.random() * Math.max(0, fishBiteMaxMs - fishBiteMinMs))
        * mp.biteFactor * weatherFishFactor(world.env.weather);
      player.fishing = { ...base, phase: 'waiting',
        biteAt: now + biteIn, windowEnd: now + biteIn + windowMs };
    }
    player.conn.send({ type: 'fish_cast_ok', resource_id: spot.id, method,
      toolId: gear.toolId, tier: gear.tier, window_ms: windowMs,
      perfect_ms: perfectMs, gearDurability: worn.left, gearBroke: worn.broke,
      ...extra });
    player.conn.send({ type: 'inventory', ...publicInventory(player) });
    persistPlayer(player);
    broadcastAoi({ type: 'fish_state', id: spot.id, by: player.id, state: 'cast',
      method }, spot.x, spot.z, player.id);
  }
  function fishEscape(player, reason, extra = {}) {
    const f = player.fishing; if (!f) return;
    player.fishing = null;
    const spot = resourcesFor(player) ? resourcesFor(player).get(f.spotId) : null;
    player.conn.send({ type: 'fish_result', caught: false, reason,
      method: f.method, resource_id: f.spotId, perfect: !!f.perfect, ...extra });
    broadcastAoi({ type: 'fish_state', id: f.spotId, by: player.id, state: 'escaped' },
      (spot || player).x, (spot || player).z, player.id);
  }
  // 路亚节奏收线：服务端按拍点时间判定命中（客户端只发按下时刻）
  function handleFishRetrieve(player) {
    const f = player.fishing;
    if (!f || f.phase !== 'lure') return;
    const now = Date.now();
    const beat = f.beats[f.beatIdx];
    let hit = false;
    if (beat !== undefined && Math.abs(now - beat) <= LURE_BEAT_WINDOW_MS) {
      hit = true; f.hits += 1; f.beatIdx += 1;
    } else {
      f.hits = Math.max(0, f.hits - 1); // 乱按扣连击
      if (beat !== undefined && now > beat + LURE_BEAT_WINDOW_MS) f.beatIdx += 1;
    }
    if (f.hits >= LURE_HITS_NEEDED) { // 鱼追饵咬钩，进提竿窗口
      f.phase = 'bite'; f.biteSent = true; f.biteAt = now;
      f.windowEnd = now + f.windowMs;
      player.conn.send({ type: 'fish_lure', resource_id: f.spotId, hit,
        hits: f.hits, hitsNeeded: LURE_HITS_NEEDED });
      player.conn.send({ type: 'fish_bite', resource_id: f.spotId, method: f.method,
        window_ms: f.windowMs, perfect_ms: f.perfectMs });
      return;
    }
    player.conn.send({ type: 'fish_lure', resource_id: f.spotId, hit,
      hits: f.hits, hitsNeeded: LURE_HITS_NEEDED,
      nextBeatInMs: f.beats[f.beatIdx] ? Math.max(0, f.beats[f.beatIdx] - now) : null });
  }
  // 撒网：时机判定 perfect/good/poor → 一网多鱼（小鱼群，传说不上网）
  function handleFishNetThrow(player) {
    const f = player.fishing;
    if (!f || f.phase !== 'net_aim') return;
    const now = Date.now();
    const off = Math.abs(now - f.idealAt);
    const grade = off <= 250 ? 'perfect' : off <= 650 ? 'good' : 'poor';
    finishNetCatch(player, grade);
  }
  function recordCatchDex(player, c, now) { // 图鉴记账（单鱼/撒网共用）
    const a = accountOf(player);
    if (!a) return { entry: { count: 1, bestKg: c.kg, bestCm: c.cm,
      firstAt: now, lastAt: now }, record: true, newSpecies: false,
      titleNew: false, dexCount: null };
    const dex = ensureFishDex(a);
    const hadTitle = dex.title === 'fishking';
    let entry = dex.entries[c.species];
    const newSpecies = !entry;
    if (!entry) entry = dex.entries[c.species] =
      { count: 0, bestKg: 0, bestCm: 0, firstAt: now, lastAt: now };
    const record = c.kg > entry.bestKg;
    entry.count += 1; entry.lastAt = now;
    if (c.kg > entry.bestKg) entry.bestKg = c.kg;
    if (c.cm > entry.bestCm) entry.bestCm = c.cm;
    ensureFishDex(a);
    const titleNew = !hadTitle && dex.title === 'fishking';
    if (titleNew) refreshPlayerTitles(player, true);
    return { entry, record, newSpecies, titleNew,
      dexCount: Object.keys(dex.entries).length };
  }
  function announceFishking(player, now) {
    broadcast({ type: 'chat_msg', channel: 'world', system: true,
      event: 'fishking_title', text: '', ts: now,
      from: { id: player.id, uid: player.uid ?? null, name: player.name,
        username: player.username || null, title: player.title || null,
        titles: [...(player.titles || [])] } });
  }
  function finishNetCatch(player, grade) {
    const f = player.fishing; if (!f) return;
    player.fishing = null;
    const now = Date.now();
    const spot = resourcesFor(player) ? resourcesFor(player).get(f.spotId) : null;
    let n = grade === 'perfect' ? 4 + Math.floor(Math.random() * 3)
      : grade === 'good' ? 2 + Math.floor(Math.random() * 3)
      : Math.floor(Math.random() * 3); // poor 0~2
    if (f.tier === 'fine' && n > 0) n = Math.min(7, n + 1); // 精良网多捞一条
    if (spot) n = Math.min(n, spot.remaining + 2); // 余量约束（下限宽容）
    const catches = [];
    let anyNew = false, anyRecord = false, titleNew = false, dexCount = null;
    for (let i = 0; i < n; i++) {
      const c = rollFishCatch({ method: 'net', tier: f.tier, junkRate: 0,
        forceSpecies: fishForceSpecies && FISH_METHOD_WEIGHTS.net[fishForceSpecies] > 0
          ? fishForceSpecies : null });
      if (c.kind !== 'fish') continue;
      catches.push({ species: c.species, rarity: c.rarity, kg: c.kg, cm: c.cm });
      player.fish[c.species] = (player.fish[c.species] | 0) + 1;
      const d = recordCatchDex(player, c, now);
      anyNew = anyNew || d.newSpecies; anyRecord = anyRecord || d.record;
      titleNew = titleNew || d.titleNew; dexCount = d.dexCount;
    }
    if (spot && catches.length) { // 耗鱼点余量（约半数，防一网捞空）
      spot.remaining = Math.max(0,
        spot.remaining - Math.max(1, Math.ceil(catches.length / 2)));
      if (spot.remaining <= 0) { spot.remaining = 0; spot.respawn_at = now + FISH_RESPAWN_MS; }
    }
    const a = accountOf(player);
    if (a) { persistPlayer(player); saveDataNow(); }
    player.conn.send({ type: 'fish_result', caught: catches.length > 0,
      reason: catches.length ? null : 'net_empty', method: 'net', grade,
      catches, count: catches.length, perfect: grade === 'perfect',
      newSpecies: anyNew, record: anyRecord, titleNew, dexCount,
      dexTotal: FISH_SPECIES.length,
      fishDex: a ? ensureFishDex(a) : null,
      title: a ? ensureFishDex(a).title : null, resource_id: f.spotId });
    player.conn.send({ type: 'inventory', ...publicInventory(player) });
    if (spot) broadcastAoi({ ...publicResource(spot), type: 'resource', by: player.id,
      chunk: chunkCodeAt(spot.x, spot.z) }, spot.x, spot.z);
    if (titleNew) announceFishking(player, now);
  }
  function handleFishHook(player, legacy = false) {
    const f = player.fishing;
    if (!f) return player.conn.send({ type: 'fish_rejected', reason: 'not_fishing' });
    if (f.phase === 'lure') return handleFishRetrieve(player); // F 键统一入口
    if (f.phase === 'net_aim') return handleFishNetThrow(player);
    if (f.phase === 'struggle') { // 挣扎中重复提竿=按住收线
      f.struggle.holding = true; return;
    }
    const now = Date.now();
    const spot = resourcesFor(player) ? resourcesFor(player).get(f.spotId) : null;
    if (now < f.biteAt - FISH_EARLY_TOL_MS) return fishEscape(player, 'too_early');
    if (now > f.windowEnd + FISH_LATE_TOL_MS || !spot || spot.remaining <= 0)
      return fishEscape(player, 'too_late');
    f.perfect = now - f.biteAt <= f.perfectMs;
    f.catch = rollFishCatch({ perfect: f.perfect, method: f.method, tier: f.tier,
      junkRate: fishJunkRate, forceSpecies: fishForceSpecies });
    const mp = FISH_METHODS[f.method] || FISH_METHODS.platform;
    const par0 = FISH_STRUGGLE[f.catch.rarity] || FISH_STRUGGLE.common;
    const par = { ...par0,
      needMs: Math.round(par0.needMs * mp.struggleNeed *
        (f.tier === 'fine' ? 0.9 : 1)),
      tensionRate: par0.tensionRate * mp.struggleTension };
    const surges = [];
    let t = now + 500 + Math.random() * 600;
    while (t < now + par.needMs * 2.2) {
      const dur = par.surgeMs[0] + Math.random() * Math.max(0, par.surgeMs[1] - par.surgeMs[0]);
      surges.push({ start: t, end: t + dur });
      t += dur + par.surgeEvery[0] +
        Math.random() * Math.max(0, par.surgeEvery[1] - par.surgeEvery[0]);
    }
    f.phase = 'struggle';
    f.struggle = { startedAt: now, lastAt: now, progress: 0, tension: 0,
      holding: legacy, legacy, needMs: par.needMs, tensionRate: par.tensionRate,
      surges, timeoutAt: now + par.needMs * 2.6 + 2500 };
    player.conn.send({ type: 'fish_hooked', resource_id: f.spotId, method: f.method,
      perfect: f.perfect, rarity: f.catch.rarity,
      strength: f.catch.rarity === 'legendary' ? 4 : f.catch.rarity === 'rare' ? 3
        : f.catch.rarity === 'uncommon' ? 2 : 1,
      need_ms: par.needMs, timeout_ms: f.struggle.timeoutAt - now });
    broadcastAoi({ type: 'fish_state', id: f.spotId, by: player.id, state: 'hooked' },
      spot.x, spot.z, player.id);
  }
  function handleFishPull(player, msg) {
    const f = player.fishing;
    if (!f || f.phase !== 'struggle') return;
    f.struggle.holding = !!msg.holding;
    f.struggle.legacy = false; // 新客户端接管后按真实按住/松开模拟
  }
  function finishFishCatch(player) {
    const f = player.fishing; if (!f) return;
    player.fishing = null;
    const now = Date.now();
    const spot = resourcesFor(player) ? resourcesFor(player).get(f.spotId) : null;
    const c = f.catch;
    if (c.kind === 'junk') { // 杂物不耗鱼点余量、不进背包
      player.conn.send({ type: 'fish_result', caught: false, reason: 'junk',
        junk: c.junk, method: f.method, resource_id: f.spotId, perfect: !!f.perfect });
      if (spot) broadcastAoi({ type: 'fish_state', id: spot.id, by: player.id,
        state: 'junk' }, spot.x, spot.z, player.id);
      return;
    }
    if (spot) {
      spot.remaining = Math.max(0, spot.remaining - 1);
      if (spot.remaining <= 0) { spot.remaining = 0; spot.respawn_at = now + FISH_RESPAWN_MS; }
    }
    player.fish[c.species] = (player.fish[c.species] | 0) + 1;
    const a = accountOf(player);
    const d = recordCatchDex(player, c, now);
    if (a) { persistPlayer(player); saveDataNow(); }
    player.conn.send({ type: 'fish_result', caught: true, species: c.species,
      rarity: c.rarity, kg: c.kg, cm: c.cm, perfect: !!f.perfect, method: f.method,
      record: d.record, newSpecies: d.newSpecies, entry: d.entry,
      dexCount: d.dexCount, dexTotal: FISH_SPECIES.length,
      fishDex: a ? ensureFishDex(a) : null,
      title: a ? ensureFishDex(a).title : null, titleNew: d.titleNew,
      resource_id: f.spotId });
    player.conn.send({ type: 'inventory', ...publicInventory(player) });
    if (spot) broadcastAoi({ ...publicResource(spot), type: 'resource', by: player.id,
      caught: c.species, chunk: chunkCodeAt(spot.x, spot.z) }, spot.x, spot.z);
    if (c.rarity === 'legendary') // 传说鱼全服公告（世界聊天系统消息，客户端四语渲染）
      broadcast({ type: 'chat_msg', channel: 'world', system: true,
        event: 'legendary_catch', species: c.species, kg: c.kg, cm: c.cm,
        text: '', ts: now,
        from: { id: player.id, uid: player.uid ?? null, name: player.name,
          username: player.username || null, title: player.title || null,
          titles: [...(player.titles || [])] } });
    if (d.titleNew) announceFishking(player, now);
  }
  function tickFishing(player, now) { // 咬钩通知/窗口过期/挣扎模拟（100ms tick）
    const f = player.fishing; if (!f) return;
    if (f.phase === 'lure') {
      if (now > f.deadline) fishEscape(player, 'lure_no_bite');
      return;
    }
    if (f.phase === 'net_aim') {
      if (now > f.deadline) fishEscape(player, 'net_missed');
      return;
    }
    if (f.phase === 'struggle') {
      const st = f.struggle;
      const dt = Math.min(0.25, Math.max(0, (now - st.lastAt) / 1000));
      st.lastAt = now;
      const surge = st.surges.some(w => now >= w.start && now <= w.end);
      const holding = st.holding && !(st.legacy && surge); // 旧客户端自动松线避挣扎
      if (holding) {
        st.progress += dt * 1000 / st.needMs * (surge ? 0.35 : 1);
        st.tension += dt * (surge ? st.tensionRate : -0.25);
      } else {
        st.tension -= dt * 0.55;
        st.progress = Math.max(0, st.progress - dt * 0.015);
      }
      st.tension = clamp(st.tension, 0, 1.15);
      player.conn.send({ type: 'fish_struggle', resource_id: f.spotId,
        progress: Math.round(clamp(st.progress, 0, 1) * 1000) / 1000,
        tension: Math.round(st.tension * 1000) / 1000, surge,
        holding: !!st.holding });
      if (st.tension >= 1) return fishEscape(player, 'struggle_escape');
      if (st.progress >= 1) return finishFishCatch(player);
      if (now > st.timeoutAt) return fishEscape(player, 'struggle_timeout');
      return;
    }
    if (!f.biteSent && now >= f.biteAt) {
      f.biteSent = true; f.phase = 'bite';
      player.conn.send({ type: 'fish_bite', resource_id: f.spotId, method: f.method,
        window_ms: f.windowMs, perfect_ms: f.perfectMs });
    } else if (now > f.windowEnd + FISH_LATE_TOL_MS) {
      fishEscape(player, 'too_late'); // 一直不提竿，鱼跑掉（不扣鱼点余量）
    }
  }

  /* ---- 二期：挖矿（敲击扣 remaining，耗尽出矿 1~2 并定时重生） ---- */
  function handleMine(player, msg) {
    const reject = (reason, r) => player.conn.send({
      ...(r ? publicResource(r) : {}),
      type: 'mine_rejected', resource_id: msg.resource_id, reason,
    });
    if (!resourcesFor(player)) return reject('no_ores');
    const r = resourcesFor(player).get(msg.resource_id);
    if (!r || r.type !== 'ore') return reject('unknown_ore');
    if (player.busId) return reject('on_bus', r);
    const now = Date.now();
    if (now - player.lastMineAt < MINE_COOLDOWN_MS / buffMul(player, 'gather')) return reject('cooldown', r);
    if (r.respawn_at || r.remaining <= 0) return reject('ore_gone', r);
    if (Math.hypot(player.x - r.x, player.z - r.z) > MINE_RANGE) return reject('too_far', r);
    player.lastMineAt = now;
    const hasPick = player.tools.stone_pick > 0; // 石镐伤害 2（石头 3->2 敲，铁铜 4->2 敲）
    if (hasPick) player.tools.stone_pick -= 1;
    r.remaining = Math.max(0, r.remaining - (hasPick ? 2 : 1));
    let mined = null;
    if (r.remaining <= 0) {
      r.remaining = 0;
      r.respawn_at = now + ORE_RESPAWN_MS;
      mined = { kind: r.kind, count: 1 + (Math.random() < 0.35 ? 1 : 0) };
      player.ores[r.kind] += mined.count;
    }
    if (mined || hasPick) {
      player.conn.send({ type: 'inventory', ...publicInventory(player) });
      persistPlayer(player);
    }
    if (hasPick && player.tools.stone_pick === 0)
      broadcast({ type: 'player_tools', id: player.id, tools: toolsSummary(player) });
    broadcastAoi({ ...publicResource(r), type: 'resource', by: player.id, mined,
      chunk: chunkCodeAt(r.x, r.z) }, r.x, r.z);
  }

  function handleBikeMount(player, msg) {
    const b = bikesFor(player).get(msg.bike_id);
    const reject = reason => player.conn.send({ type: 'bike_rejected', bike_id: msg.bike_id, reason });
    if (!b) return reject('unknown_bike');
    if (player.busId) return reject('on_bus');
    if (player.bikeId) return reject('already_riding');
    if (b.riderId) return reject('bike_taken');
    if (Math.hypot(player.x - b.x, player.z - b.z) > MOUNT_RANGE) return reject('too_far');
    b.riderId = player.id; b.idleSince = null;
    player.bikeId = b.id;
    broadcastAoi({ type: 'bike', ...publicBike(b), chunk: chunkCodeAt(b.x, b.z) }, b.x, b.z);
  }

  function handleBikeDismount(player, msg) {
    const b = bikesFor(player).get(msg.bike_id);
    if (!b || b.riderId !== player.id) return;
    if (finite(msg.x) && finite(msg.z) &&
        Math.hypot(msg.x - player.x, msg.z - player.z) <= 5) {
      b.x = clamp(msg.x, -BOUND, BOUND); b.z = clamp(msg.z, -BOUND, BOUND);
    } else { b.x = player.x; b.z = player.z; }
    if (finite(msg.heading)) b.heading = msg.heading;
    b.riderId = null; b.idleSince = Date.now();
    player.bikeId = null;
    broadcastAoi({ type: 'bike', ...publicBike(b), chunk: chunkCodeAt(b.x, b.z) }, b.x, b.z);
  }

  /* ---- 公交车：上车扣 0.5 豆币全程票，服务端记账；访客免费；到站停靠才可上下车 ---- */
  function handleBusBoard(player, msg) {
    const reject = reason => player.conn.send({ type: 'bus_rejected', bus_id: msg.bus_id, reason });
    const bus = world.buses.find(b => b.id === msg.bus_id);
    if (!bus) return reject('unknown_bus');
    if (player.busId) return reject('already_on_bus');
    if (player.bikeId) return reject('riding_bike');
    const st = busNow(bus);
    if (st.state !== 'dwell') return reject('not_dwelling');
    if (Math.hypot(player.x - st.x, player.z - st.z) > BUS_BOARD_RANGE) return reject('too_far');
    const isGuest = !player.usernameLower; // 访客无钱包：免费乘车
    const fare = isGuest ? 0 : BUS_FARE_COINS;
    if (!isGuest && roundCoins(player.coins) < fare)
      return reject('not_enough_coins'); // 豆币不足不能上车
    if (fare > 0) player.coins = roundCoins(player.coins - fare); // 全程票价，上车扣一次
    player.busId = bus.id;
    player.fishing = null;
    player.x = st.x; player.z = st.z; player.heading = st.heading;
    reindexPlayer(player);
    player.lastMoveAt = Date.now();
    player.conn.send({ type: 'inventory', ...publicInventory(player) });
    persistPlayer(player); // 扣费落盘（访客无账号自动跳过）
    broadcast({ type: 'bus_passenger', bus_id: bus.id, playerId: player.id,
      action: 'board', stopIndex: st.stopIndex, fareCoins: fare, guest: isGuest,
      passengers: busPassengers(bus.id, player.group) });
    broadcast(busSnapshot(player.group), null, player.group);
    log(`[maodou] ${player.id}「${player.name}」在 ${BUS_STOPS[st.stopIndex][1]} 站上 ${bus.id}，扣 ${fare} 豆币${isGuest ? '（访客免费）' : ''}`);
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
    reindexPlayer(player);
    player.heading = st.heading;
    player.lastMoveAt = Date.now();
    const stopIndex = st.stopIndex;
    player.busId = null;
    broadcast({ type: 'bus_passenger', bus_id: bus.id, playerId: player.id,
      action: 'alight', stopIndex, x: player.x, z: player.z,
      passengers: busPassengers(bus.id, player.group) });
    broadcast(busSnapshot(player.group), null, player.group);
    log(`[maodou] ${player.id}「${player.name}」在 ${BUS_STOPS[stopIndex][1]} 站下车`);
  }


  /* ---- 体验包：一次免费改名（账号专属，服务端权威） ----
     规则：每账号（含老账号迁移补发）一次免费改名；昵称 1~12 字、敏感词拒绝、
     与他人昵称/用户名不重名（大小写不敏感）；同名不消耗次数；改后广播
     player_rename 并刷新好友/队伍状态与地块主人名。 */
  function handleRename(player, msg) {
    const reject = reason => player.conn.send({ type: 'rename_rejected', reason });
    const a = accountOf(player);
    if (!a) return reject('need_account'); // 访客不可改名
    if (a.renameUsed) return reject('rename_used');
    const name = String(msg.displayName || '').replace(/\s+/g, ' ').trim();
    if (!name || [...name].length > 12 || /[\u0000-\u001f\u007f]/.test(name))
      return reject('bad_name');
    if (filterChat(name) !== name) return reject('bad_name'); // 敏感词
    if (name === a.displayName) return reject('same_name');
    const lower = name.toLowerCase();
    for (const other of world.accounts.values()) {
      if (other === a) continue;
      if (String(other.displayName || '').toLowerCase() === lower ||
          String(other.username || '').toLowerCase() === lower)
        return reject('name_taken');
    }
    const oldName = a.displayName;
    a.displayName = name; a.renameUsed = true; player.name = name;
    for (const lease of world.plots.values())
      if (lease.ownerLower === player.usernameLower) lease.ownerName = name;
    saveDataNow();
    player.conn.send({ type: 'rename_ok', displayName: name, renameUsed: true });
    broadcast({ type: 'player_rename', id: player.id, uid: player.uid ?? null,
      username: player.username, displayName: name }, player.id);
    // 好友/队友列表里的昵称同步刷新（含自己）
    pushFriendState(player.usernameLower);
    for (const un of a.friends || []) pushFriendState(un);
    if (player.teamId) pushTeamState(world.teams.get(player.teamId));
    log(`[maodou] 账号 ${a.id} 改名「${oldName}」->「${name}」`);
  }

  /* ---- 三期：世界聊天（world/team/friend 私聊，服务端过滤+限速） ---- */
  function handleChat(player, msg) {
    const reject = reason => player.conn.send({ type: 'chat_rejected', reason });
    const a = accountOf(player);
    if (!a) return reject('need_account'); // 访客世界聊天只读，发言须注册账号
    if (a.bannedUntil && a.bannedUntil > Date.now()) return reject('banned');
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
      from: { id: player.id, uid: player.uid ?? null, name: player.name,
        username: player.username, title: player.title || null,
        titles: [...(player.titles || [])] } };
    if (channel === 'world') { broadcast(out, null, player.group); return; }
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
      const q = String(msg.query ?? '').trim().toLowerCase().slice(0, 32);
      const idMatch = /^#?(\d+)$/.exec(q); // 支持数字ID或 #0001 搜索
      const uidQuery = idMatch ? parseInt(idMatch[1], 10) : null;
      const results = [];
      if (q) for (const [un, acc] of world.accounts) {
        if (un === me) continue;
        // 旧号兼容：查 10001 也匹配迁移后的新 uid 1
        if ((uidQuery !== null && (acc.uid === uidQuery ||
              (uidQuery >= 10001 && acc.uid === uidQuery - 10000))) ||
            un.includes(q) || acc.displayName.toLowerCase().includes(q))
          results.push({ username: acc.username, uid: acc.uid ?? null,
            displayName: acc.displayName,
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
      questOnEvent(player, 'social'); // 六期社交任务进度
      const otherOn = onlineByUsername.get(toUn);
      if (otherOn) questOnEvent(otherOn, 'social');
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
      pushTeamState(team);
      for (const un of team.members) { // 六期社交任务进度
        const on = onlineByUsername.get(un); if (on) questOnEvent(on, 'social'); }
      return;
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
    // 举报须选类型：辱骂 abuse / 开挂 hack / 作弊 cheat / 其他 other
    const category = String(msg.category || '');
    if (!REPORT_CATEGORIES.includes(category))
      return player.conn.send({ type: 'report_rejected', reason: 'bad_category' });
    world.reports.push({ id: 'r' + Date.now().toString(36) +
        Math.floor(Math.random() * 1e6).toString(36),
      from: player.username || player.name, to: toUn, category,
      reason: String(msg.reason || '').slice(0, 200), ts: Date.now(),
      handled: false });
    saveData();
    player.conn.send({ type: 'report_ok', username: msg.username, category });
    log(`[maodou] 收到举报(${category}) -> ${toUn}（共 ${world.reports.length} 条待处理）`);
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

  /* ---- 四期经济：豆币/收购站/玩家交易/交易行（服务端权威，原子结算） ----
     豆币只在游戏内循环，不与人民币兑换、不提现、不开放真实货币购买。 */
  function econReject(player, reason, extra = {}) {
    player.conn.send({ type: 'economy_rejected', reason, ...extra });
  }
  function pushInventory(player) {
    player.conn.send({ type: 'inventory', ...publicInventory(player) });
    persistPlayer(player);
  }
  function logEconomy(entry) {
    world.economyLog.push({ ts: Date.now(), ...entry });
    if (world.economyLog.length > 500) world.economyLog.splice(0, world.economyLog.length - 500);
  }
  // 账号物资视图：在线玩家以 player 为准，离线以 account.inventory 为准
  function accountInvView(usernameLower) {
    const on = onlineByUsername.get(usernameLower);
    if (on) return { inv: on, coinsObj: on, online: on };
    const a = world.accounts.get(usernameLower);
    if (!a) return null;
    if (!a.inventory) a.inventory = { wood: 0, fish: {}, ores: {}, farm: sanitizeCounts(null, FARM_ITEM_IDS), food: sanitizeCounts(null, FOOD_IDS), gear: sanitizeGear(null) };
    ensureFoodInv(a.inventory);
    if (!a.inventory.gear) a.inventory.gear = sanitizeGear(null);
    return { inv: a.inventory, coinsObj: a, online: null };
  }
  function syncAccountCoins(usernameLower) {
    const a = world.accounts.get(usernameLower);
    const on = onlineByUsername.get(usernameLower);
    if (a && on) { a.coins = roundCoins(on.coins); a.inventory = publicInventory(on); }
  }

  function handleShopSell(player, msg) {
    const a = accountOf(player);
    if (!a) return econReject(player, 'need_account');
    if (player.busId) return econReject(player, 'on_bus');
    const item = String(msg.item || '');
    if (item === 'fertilizer' || item.startsWith('seed_'))
      return econReject(player, 'not_buyback', { item });
    if (!ITEM_IDS.includes(item)) return econReject(player, 'unknown_item');
    if (!validQty(msg.qty)) return econReject(player, 'bad_qty');
    if (Math.hypot(player.x - SHOP.x, player.z - SHOP.z) > SHOP.range)
      return econReject(player, 'too_far_shop');
    if (itemCount(player, item) < msg.qty) return econReject(player, 'not_enough_item');
    const gain = SELL_PRICES[item] * msg.qty;
    if (player.coins + gain > COIN_MAX) return econReject(player, 'coin_overflow');
    addItemTo(player, item, -msg.qty);
    player.coins = roundCoins(player.coins + gain);
    logEconomy({ kind: 'shop_sell', user: player.usernameLower, item, qty: msg.qty, coins: gain });
    player.conn.send({ type: 'shop_result', item, qty: msg.qty, gain, coins: player.coins });
    pushInventory(player); saveData();
    questOnEvent(player, 'sell'); // 六期主线卖货进度
  }


  /* ---- 种田：服务端权威生长 + 离线推进（村镇共享协议） ----
     world.farm: plotId -> {cells:{idx:{state:'tilled'|'growing',crop,progress,
     wateredUntil,fertilized,plantedAt}}}，持久化；地块到期/释放清田。
     生长 tick 每 farmTickMs（默认 20s）推进：rate=dt/(growMs*scale) *
     (浇水?1.6:0.7) * (雨?1.8:1) * (施肥?1.5:1)；雨天自动浇水延长保湿。
     scale=MAODOU_FARM_GROW_SCALE（默认 1；自检设小值加速，如 0.01=快100倍）。
     服务器重启按 lastFarmTick 补算（当前天气近似）。progress 封顶 1。 */
  function farmSnapshot() {
    const out = {};
    for (const [pid, pf] of Object.entries(world.farm || {})) {
      const cells = {};
      for (const [idx, cell] of Object.entries(pf.cells || {}))
        cells[idx] = { state: cell.state, crop: cell.crop || null,
          progress: Math.round((cell.progress || 0) * 10000) / 10000,
          stage: cell.state === 'growing' ? farmStage(cell.progress || 0) : null,
          wateredUntil: cell.wateredUntil || 0,
          fertilized: !!cell.fertilized, plantedAt: cell.plantedAt || null };
      if (Object.keys(cells).length) out[pid] = { cells };
    }
    return out;
  }
  function broadcastFarm() {
    broadcast({ type: 'farm_state', farm: farmSnapshot(), serverTime: Date.now() });
  }
  function farmAdvance(dtMs, now = Date.now()) {
    if (!(dtMs > 0)) return false;
    const rain = world.env.weather === 'rain' || world.env.weather === 'heavy_rain';
    const scale = farmGrowScale > 0 ? farmGrowScale : 1;
    let changed = false;
    for (const pf of Object.values(world.farm || {})) {
      for (const cell of Object.values(pf.cells || {})) {
        if (cell.state !== 'growing' || !FARM_CROPS[cell.crop]) continue;
        if (rain && (cell.wateredUntil || 0) < now + FARM_WATER_MS)
          cell.wateredUntil = now + FARM_WATER_MS; // 雨天自动视为浇水
        if ((cell.progress || 0) >= 1) continue;
        const watered = rain || (cell.wateredUntil || 0) > now;
        const rate = dtMs / (FARM_CROPS[cell.crop].growMs * scale) *
          (watered ? 1.6 : 0.7) * (rain ? 1.8 : 1) * (cell.fertilized ? 1.5 : 1) *
          seasonCropFactor(currentSeasonFestival(now).season, cell.crop);
        const next = Math.min(1, (cell.progress || 0) + rate);
        if (next !== cell.progress) { cell.progress = next; changed = true; }
      }
    }
    return changed;
  }
  function clearFarm(plotId) {
    if (world.farm && world.farm[plotId]) { delete world.farm[plotId]; return true; }
    return false;
  }
  function isTeammateOf(player, ownerLower) {
    if (!player.usernameLower || !ownerLower) return false;
    if (player.usernameLower === ownerLower) return true;
    for (const team of world.teams.values())
      if (team.members.includes(ownerLower) &&
          team.members.includes(player.usernameLower)) return true;
    const ownerAcc = world.accounts.get(ownerLower);
    return !!(ownerAcc && ownerAcc.teamId && player.teamId &&
      player.teamId === ownerAcc.teamId);
  }
  function handleShopBuy(player, msg) {
    const reject = reason => econReject(player, reason, { action: 'shop_buy',
      item: String(msg.item || '') });
    const a = accountOf(player);
    if (!a) return reject('need_account');
    if (player.busId) return reject('on_bus');
    const item = String(msg.item || '');
    if (!(item in FARM_BUY_PRICES)) return reject('unknown_item'); // 只卖种子/肥料/幼崽
    if (!validQty(msg.qty)) return reject('bad_qty');
    if (Math.hypot(player.x - SHOP.x, player.z - SHOP.z) > SHOP.range)
      return reject('too_far_shop');
    const cost = FARM_BUY_PRICES[item] * msg.qty;
    if (player.coins < cost) return reject('not_enough_coins');
    if (itemCount(player, item) + msg.qty > ITEM_MAX) return reject('item_overflow');
    player.coins = roundCoins(player.coins - cost);
    addItemTo(player, item, msg.qty);
    logEconomy({ kind: 'shop_buy', user: player.usernameLower, item,
      qty: msg.qty, coins: cost });
    player.conn.send({ type: 'shop_bought', item, qty: msg.qty, cost,
      coins: player.coins });
    pushInventory(player); saveData();
  }
  function handleFarm(player, msg) {
    const action = String(msg.action || '');
    const fail = reason => player.conn.send({ type: 'farm_result', ok: false,
      action, plotId: msg.plotId || null,
      cell: Number.isInteger(msg.cell) ? msg.cell : null, reason });
    const a = accountOf(player);
    if (!a) return fail('need_account'); // 访客拒绝（显眼报错，不静默）
    if (player.busId) return fail('on_bus');
    if (!['till','plant','water','fertilize','harvest'].includes(action))
      return fail('unknown_action');
    expirePlots();
    const plot = PLOT_BY_ID.get(String(msg.plotId || ''));
    if (!plot) return fail('unknown_plot');
    const idx = msg.cell;
    if (!Number.isInteger(idx) || idx < 0 || idx >= FARM_CELLS_PER_PLOT)
      return fail('bad_cell');
    const lease = world.plots.get(plot.id);
    if (!lease) return fail('plot_free');
    const me = player.usernameLower;
    const isOwner = lease.ownerLower === me;
    // 权限：till/plant/fertilize/harvest 仅主人；water 主人或主人队友
    if (action === 'water') {
      if (!isOwner && !isTeammateOf(player, lease.ownerLower))
        return fail('not_owner_or_teammate');
    } else if (!isOwner) return fail('not_owner');
    const center = farmCellCenter(plot, idx);
    const inPlot = Math.abs(player.x - plot.x) <= plot.size / 2 &&
                   Math.abs(player.z - plot.z) <= plot.size / 2;
    if (!inPlot && Math.hypot(player.x - center.x, player.z - center.z) > 6)
      return fail('too_far');
    if (!world.farm[plot.id]) world.farm[plot.id] = { cells: {} };
    const cells = world.farm[plot.id].cells;
    const cell = cells[idx] || null;
    const done = (extra = {}) => {
      player.conn.send({ type: 'farm_result', ok: true, action,
        plotId: plot.id, cell: idx, ...extra });
      broadcastFarm(); saveDataNow();
    };
    if (action === 'till') {
      if (cell) return fail('cell_occupied');
      // 建筑占用冲突：地面层建筑中心压住田格则拒绝（明示，不崩、不静默）
      const clash = (lease.buildings || []).some(b => {
        if ((b.level || 0) !== 0) return false;
        const bx = plot.x - plot.size / 2 + (b.gx + 0.5) * PLOT_CELL;
        const bz = plot.z - plot.size / 2 + (b.gz + 0.5) * PLOT_CELL;
        return Math.hypot(bx - center.x, bz - center.z) < 2.0;
      });
      if (clash) return fail('cell_occupied_building');
      cells[idx] = { state: 'tilled', crop: null, progress: 0,
        wateredUntil: 0, fertilized: false, plantedAt: null };
      return done();
    }
    if (!cell) return fail('not_tilled');
    if (action === 'plant') {
      if (cell.state !== 'tilled') return fail('cell_occupied');
      const crop = String(msg.crop || '');
      if (!FARM_CROPS[crop]) return fail('unknown_crop');
      const seed = FARM_CROPS[crop].seed;
      if (itemCount(player, seed) < 1) return fail('not_enough_seed');
      addItemTo(player, seed, -1);
      cell.state = 'growing'; cell.crop = crop; cell.progress = 0;
      cell.fertilized = false; cell.plantedAt = Date.now();
      pushInventory(player);
      return done({ crop });
    }
    if (action === 'water') {
      cell.wateredUntil = Date.now() + FARM_WATER_MS;
      return done({ wateredUntil: cell.wateredUntil });
    }
    if (action === 'fertilize') {
      if (cell.state !== 'growing') return fail('not_growing');
      if (cell.fertilized) return fail('already_fertilized');
      if (itemCount(player, 'fertilizer') < 1) return fail('not_enough_fertilizer');
      addItemTo(player, 'fertilizer', -1);
      cell.fertilized = true;
      pushInventory(player);
      return done();
    }
    // harvest
    if (cell.state !== 'growing') return fail('not_growing');
    if ((cell.progress || 0) < 1) return fail('not_mature');
    const product = FARM_CROPS[cell.crop].product;
    const qty = 2 + Math.floor(Math.random() * 3) + (cell.fertilized ? 1 : 0); // 2-4，施肥+1
    if (itemCount(player, product) + qty > ITEM_MAX) return fail('item_overflow');
    addItemTo(player, product, qty);
    const cropDone = cell.crop;
    cells[idx] = { state: 'tilled', crop: null, progress: 0,
      wateredUntil: cell.wateredUntil || 0, fertilized: false, plantedAt: null };
    logEconomy({ kind: 'farm_harvest', user: me, plot: plot.id, cell: idx,
      crop: cropDone, item: product, qty });
    pushInventory(player);
    return done({ crop: cropDone, yield: { item: product, qty } });
  }

  /* ---- 养殖：服务端权威成长/产出 + 离线推进（村镇共享协议） ----
     world.ranch: plotId -> {animals:{id:{kind,progress(0..1,>=1成年),
     fedUntil,productReady,nextProductAt,seed}}}，持久化；地块到期/释放清理。
     推进挂 farm 同一 tick（farmTimer）与同一 lastFarmTick 离线补算：
     成长 rate=dt/(growMs*scale)*(喂食期1.6/未喂0.5)，喂食期按
     [now-dt,now] 与 fedUntil 交集精确切分（离线长时段不全按未喂算）；
     成年时刻按平均倍率反推，nextProductAt=成年时刻+productMs*scale，
     已过则直接 productReady（离线回来蛋已下好）。成年后未喂也产，
     间隔照常。scale=MAODOU_RANCH_GROW_SCALE（默认 1；自检设小值加速）。 */
  function ranchSnapshot(now = Date.now()) {
    const out = {};
    for (const [pid, pr] of Object.entries(world.ranch || {})) {
      const animals = {};
      for (const [aid, an] of Object.entries(pr.animals || {}))
        animals[aid] = { kind: an.kind,
          progress: Math.round((an.progress || 0) * 10000) / 10000,
          adult: (an.progress || 0) >= 1,
          productReady: !!an.productReady,
          fed: (an.fedUntil || 0) > now,
          seed: an.seed | 0 };
      if (Object.keys(animals).length) out[pid] = { animals };
    }
    return out;
  }
  function broadcastRanch() {
    broadcast({ type: 'ranch_state', ranch: ranchSnapshot(), serverTime: Date.now() });
  }
  function ranchAdvance(dtMs, now = Date.now()) {
    if (!(dtMs > 0)) return false;
    const scale = ranchGrowScale > 0 ? ranchGrowScale : 1;
    let changed = false;
    for (const pr of Object.values(world.ranch || {})) {
      for (const an of Object.values(pr.animals || {})) {
        const cfg = RANCH_KINDS[an.kind];
        if (!cfg) continue;
        // 饱腹刚过期也要广播一次（客户端 fed 图标熄灭）
        if ((an.fedUntil || 0) > now - dtMs && (an.fedUntil || 0) <= now)
          changed = true;
        if ((an.progress || 0) < 1) {
          const fedMs = Math.max(0, Math.min(dtMs,
            Math.min(now, an.fedUntil || 0) - (now - dtMs)));
          const factor = (fedMs * 1.6 + (dtMs - fedMs) * 0.5) / dtMs;
          const before = an.progress || 0;
          const next = before + dtMs * factor / (cfg.growMs * scale);
          if (next >= 1) {
            // 反推成年时刻，产物计时从成年那刻起（离线补算不丢蛋）
            const msToAdult = (1 - before) * cfg.growMs * scale / factor;
            an.progress = 1;
            an.nextProductAt = (now - dtMs) + msToAdult + cfg.productMs * scale;
            an.productReady = now >= an.nextProductAt;
          } else an.progress = next;
          if (an.progress !== before) changed = true;
        } else if (!an.productReady) {
          if (!(an.nextProductAt > 0)) {
            an.nextProductAt = now + cfg.productMs * scale; changed = true;
          } else if (now >= an.nextProductAt) {
            an.productReady = true; changed = true;
          }
        }
      }
    }
    return changed;
  }
  function clearRanch(plotId) {
    if (world.ranch && world.ranch[plotId]) { delete world.ranch[plotId]; return true; }
    return false;
  }
  function handleRanch(player, msg) {
    const action = String(msg.action || '');
    const fail = reason => player.conn.send({ type: 'ranch_result', ok: false,
      action, plotId: msg.plotId || null,
      animalId: typeof msg.animalId === 'string' ? msg.animalId : null, reason });
    const a = accountOf(player);
    if (!a) return fail('need_account'); // 访客拒绝（显眼报错，不静默）
    if (player.busId) return fail('on_bus');
    if (!['place','feed','collect','sell'].includes(action))
      return fail('unknown_action');
    expirePlots();
    const plot = PLOT_BY_ID.get(String(msg.plotId || ''));
    if (!plot) return fail('unknown_plot');
    const lease = world.plots.get(plot.id);
    if (!lease) return fail('plot_free');
    const me = player.usernameLower;
    const isOwner = lease.ownerLower === me;
    // 权限：place/collect/sell 仅主人；feed 主人或主人队友（同 farm 浇水规则，
    // 陌生人帮喂报 not_owner_or_teammate，不误报 not_owner）
    if (action === 'feed') {
      if (!isOwner && !isTeammateOf(player, lease.ownerLower))
        return fail('not_owner_or_teammate');
    } else if (!isOwner) return fail('not_owner');
    // 距离：sell 是卖给收购站，须站在收购站旁（同 shop_sell 的 SHOP.range，
    // 不要求同时在地块边——地块距收购站 56 米以上，双重要求永远卖不掉）；
    // 其余动作站在地块内或距地块矩形 ≤6 米（参照 farm 距离校验）
    if (action === 'sell') {
      if (Math.hypot(player.x - SHOP.x, player.z - SHOP.z) > SHOP.range)
        return fail('too_far_shop');
    } else if (plotRectDist(player.x, player.z, plot) > 6)
      return fail('too_far');
    if (!world.ranch[plot.id]) world.ranch[plot.id] = { animals: {} };
    const animals = world.ranch[plot.id].animals;
    const done = (extra = {}) => {
      if (!Object.keys(animals).length) delete world.ranch[plot.id];
      player.conn.send({ type: 'ranch_result', ok: true, action,
        plotId: plot.id, ...extra });
      broadcastRanch(); saveDataNow();
    };
    if (action === 'place') {
      const kind = String(msg.kind || '');
      const cfg = RANCH_KINDS[kind];
      if (!cfg) return fail('unknown_kind');
      if (Object.keys(animals).length >= RANCH_MAX_PER_PLOT) return fail('full');
      if (itemCount(player, cfg.young) < 1) return fail('no_young');
      addItemTo(player, cfg.young, -1);
      const seq = world.nextAnimalSeq++;
      const animalId = 'a' + seq;
      animals[animalId] = { kind, progress: 0, fedUntil: 0,
        productReady: false, nextProductAt: 0,
        // 确定性位置种子：村/镇客户端同 seed 推同站位/游走相位
        seed: (seq * 1103515245 + 12345) & 0x7fffffff };
      logEconomy({ kind: 'ranch_place', user: me, plot: plot.id,
        animal: animalId, animalKind: kind });
      pushInventory(player);
      return done({ animalId, kind });
    }
    const animalId = String(msg.animalId || '');
    const an = animals[animalId];
    if (!an || !RANCH_KINDS[an.kind]) return fail('no_animal');
    const cfg = RANCH_KINDS[an.kind];
    if (action === 'feed') {
      const feedItem = String(msg.feedItem || '');
      if (!RANCH_FEED_ITEMS.includes(feedItem) ||
          itemCount(player, feedItem) < 1) return fail('no_feed');
      addItemTo(player, feedItem, -1);
      // 延长：从 max(now, 现 fedUntil) 起 +5 分钟（连喂不浪费剩余饱腹）
      an.fedUntil = Math.max(Date.now(), an.fedUntil || 0) + RANCH_FEED_MS;
      pushInventory(player);
      return done({ animalId, kind: an.kind, fedUntil: an.fedUntil });
    }
    if (action === 'collect') {
      if (!an.productReady) return fail('not_ready');
      const qty = an.kind === 'sheep' ? 1 + Math.floor(Math.random() * 2) : 1; // 羊毛 1~2
      if (itemCount(player, cfg.product) + qty > ITEM_MAX)
        return fail('item_overflow');
      addItemTo(player, cfg.product, qty);
      an.productReady = false;
      const scale = ranchGrowScale > 0 ? ranchGrowScale : 1;
      an.nextProductAt = Date.now() + cfg.productMs * scale;
      logEconomy({ kind: 'ranch_collect', user: me, plot: plot.id,
        animal: animalId, animalKind: an.kind, item: cfg.product, qty });
      pushInventory(player);
      return done({ animalId, kind: an.kind,
        yield: { item: cfg.product, qty } });
    }
    // sell：成年整只卖给收购站（豆币入账，动物移除）
    if ((an.progress || 0) < 1) return fail('not_adult');
    if (player.coins + cfg.adultPrice > COIN_MAX) return fail('coin_overflow');
    delete animals[animalId];
    player.coins = roundCoins(player.coins + cfg.adultPrice);
    logEconomy({ kind: 'ranch_sell', user: me, plot: plot.id,
      animal: animalId, animalKind: an.kind, coins: cfg.adultPrice });
    pushInventory(player);
    return done({ animalId, kind: an.kind, coins: player.coins,
      gain: cfg.adultPrice });
  }

  /* 面对面交易：请求 -> 双方报价 -> 双方确认锁定 -> 原子交换。
     任一方改动报价重置双方确认（防诈骗）；距离/余额/物资确认时复检。 */
  function tradeStateMsg(trade, forPlayer) {
    const other = trade.a === forPlayer.usernameLower ? trade.b : trade.a;
    const otherAcc = world.accounts.get(other);
    return { type: 'trade_state', tradeId: trade.id, status: trade.status,
      me: { ...trade.offers[forPlayer.usernameLower] },
      other: { username: otherAcc ? otherAcc.username : other,
        displayName: otherAcc ? otherAcc.displayName : other,
        ...trade.offers[other] } };
  }
  function pushTradeState(trade) {
    for (const un of [trade.a, trade.b]) {
      const on = onlineByUsername.get(un);
      if (on) on.conn.send(tradeStateMsg(trade, on));
    }
  }
  function closeTrade(trade, reason) {
    world.trades.delete(trade.id);
    for (const un of [trade.a, trade.b]) {
      const on = onlineByUsername.get(un);
      if (on && on.tradeId === trade.id) on.tradeId = null;
      if (on && reason) on.conn.send({ type: 'trade_closed', tradeId: trade.id, reason });
    }
  }
  function sanitizeOffer(player, offer) {
    if (!offer || typeof offer !== 'object') return null;
    const items = {};
    for (const [item, qty] of Object.entries(offer.items || {})) {
      if (!TRADE_ITEM_IDS.includes(item)) return null;
      if (qty === 0) continue;
      if (!validQty(qty)) return null;
      if (itemCount(player, item) < qty) return null;
      items[item] = qty;
    }
    if (!validCoins(offer.coins | 0) || offer.coins !== (offer.coins | 0)) return null;
    if (player.coins < offer.coins) return null;
    return { items, coins: offer.coins, confirmed: false };
  }
  function handleTrade(player, msg) {
    const a = accountOf(player);
    if (!a) return econReject(player, 'need_account');
    const me = player.usernameLower;
    if (msg.type === 'trade_request') {
      if (player.tradeId) return econReject(player, 'already_trading');
      if (player.busId) return econReject(player, 'on_bus');
      let toUn = String(msg.username || '').toLowerCase();
      if (!toUn && msg.playerId) {
        const tp = world.players.get(msg.playerId);
        if (!tp || !tp.usernameLower) return econReject(player, 'need_account_target');
        toUn = tp.usernameLower;
      }
      const target = onlineByUsername.get(toUn);
      if (!target || toUn === me) return econReject(player, 'no_such_user');
      if (target.tradeId) return econReject(player, 'target_busy');
      if (Math.hypot(target.x - player.x, target.z - player.z) > TRADE_RANGE)
        return econReject(player, 'too_far');
      const trade = { id: 'tr' + (world.nextTradeSeq++), a: me, b: toUn,
        status: 'pending', exp: Date.now() + TRADE_REQUEST_TTL_MS,
        offers: { [me]: { items: {}, coins: 0, confirmed: false },
                  [toUn]: { items: {}, coins: 0, confirmed: false } } };
      world.trades.set(trade.id, trade);
      world.tradeRequests.set(toUn, { tradeId: trade.id, from: me, exp: trade.exp });
      target.conn.send({ type: 'trade_request_received', tradeId: trade.id,
        from: player.username, fromName: player.name });
      return player.conn.send({ type: 'trade_request_sent', tradeId: trade.id,
        username: target.username });
    }
    if (msg.type === 'trade_respond') {
      const req = world.tradeRequests.get(me);
      world.tradeRequests.delete(me);
      const trade = req && world.trades.get(req.tradeId);
      if (!trade || req.exp < Date.now() || trade.id !== msg.tradeId) {
        if (trade) closeTrade(trade, 'expired');
        return econReject(player, 'trade_expired');
      }
      if (!msg.accept) return closeTrade(trade, 'declined');
      const other = onlineByUsername.get(trade.a);
      if (!other || Math.hypot(other.x - player.x, other.z - player.z) > TRADE_RANGE)
        return closeTrade(trade, 'too_far');
      if (player.tradeId || other.tradeId) return closeTrade(trade, 'busy');
      trade.status = 'active';
      player.tradeId = trade.id; other.tradeId = trade.id;
      return pushTradeState(trade);
    }
    const trade = player.tradeId ? world.trades.get(player.tradeId) : null;
    if (!trade || trade.status !== 'active') return econReject(player, 'no_trade');
    if (msg.type === 'trade_cancel') return closeTrade(trade, 'cancelled');
    if (msg.type === 'trade_offer') {
      const offer = sanitizeOffer(player, msg.offer);
      if (!offer) return econReject(player, 'bad_offer');
      trade.offers[me] = offer;
      // 任一改动重置双方确认（防最后一秒换货诈骗）
      trade.offers[trade.a].confirmed = false;
      trade.offers[trade.b].confirmed = false;
      return pushTradeState(trade);
    }
    if (msg.type === 'trade_confirm') {
      trade.offers[me].confirmed = true;
      if (!trade.offers[trade.a].confirmed || !trade.offers[trade.b].confirmed)
        return pushTradeState(trade);
      // 双方确认：复检距离/物资/豆币后原子交换（同步执行，无 await 间隙）
      const pa = onlineByUsername.get(trade.a), pb = onlineByUsername.get(trade.b);
      if (!pa || !pb) return closeTrade(trade, 'offline');
      if (Math.hypot(pa.x - pb.x, pa.z - pb.z) > TRADE_RANGE) {
        trade.offers[trade.a].confirmed = trade.offers[trade.b].confirmed = false;
        pushTradeState(trade);
        return econReject(player, 'too_far');
      }
      for (const [p, un] of [[pa, trade.a], [pb, trade.b]]) {
        const off = trade.offers[un];
        if (p.coins < off.coins) { pushTradeState(trade); return econReject(player, 'not_enough_coins'); }
        for (const [item, qty] of Object.entries(off.items))
          if (itemCount(p, item) < qty) { pushTradeState(trade); return econReject(player, 'not_enough_item'); }
      }
      if (pa.coins - trade.offers[trade.a].coins + trade.offers[trade.b].coins > COIN_MAX ||
          pb.coins - trade.offers[trade.b].coins + trade.offers[trade.a].coins > COIN_MAX)
        return econReject(player, 'coin_overflow');
      for (const [from, to, un] of [[pa, pb, trade.a], [pb, pa, trade.b]]) {
        const off = trade.offers[un];
        from.coins = roundCoins(from.coins - off.coins); to.coins = roundCoins(to.coins + off.coins);
        for (const [item, qty] of Object.entries(off.items)) {
          const durs = addItemTo(from, item, -qty); // 渔具耐久随实例转移
          addItemTo(to, item, qty, durs);
        }
      }
      logEconomy({ kind: 'trade', a: trade.a, b: trade.b,
        offerA: trade.offers[trade.a], offerB: trade.offers[trade.b] });
      const doneId = trade.id;
      closeTrade(trade, null);
      for (const p of [pa, pb]) {
        p.conn.send({ type: 'trade_done', tradeId: doneId });
        pushInventory(p);
      }
      saveDataNow();
      log(`[maodou] 交易完成 ${trade.a} <-> ${trade.b}`);
    }
  }

  /* 交易行：挂单物资托管扣除；购买原子成交，手续费 5% 向上取整回收；
     撤销/过期退回物资到账号背包（离线也退，下次登录可见）。 */
  function publicListing(l) {
    const seller = world.accounts.get(l.seller);
    return { id: l.id, seller: seller ? seller.username : l.seller,
      sellerName: seller ? seller.displayName : l.seller,
      side: l.side === 'buy' ? 'buy' : 'sell', // sell=挂卖 buy=求购
      item: l.item, qty: l.qty, price: l.price,
      gearDurs: Array.isArray(l.gearDurs) ? [...l.gearDurs] : null,
      createdAt: l.createdAt, expiresAt: l.expiresAt };
  }
  // 挂单退回：挂卖退物资（渔具带耐久），求购退托管豆币
  function refundListing(l) {
    const view = accountInvView(l.seller);
    if (!view) return null;
    if (l.side === 'buy') {
      view.coinsObj.coins = roundCoins(
        Math.min(COIN_MAX, roundCoins(view.coinsObj.coins) + l.price * l.qty));
    } else addItemTo(view.inv, l.item, l.qty, l.gearDurs);
    return view;
  }
  function expireListings() {
    const now = Date.now();
    for (const l of [...world.listings.values()]) {
      if (l.status !== 'active' || l.expiresAt > now) continue;
      world.listings.delete(l.id);
      const view = refundListing(l);
      if (view) {
        if (view.online) pushInventory(view.online); else saveData();
        if (view.online) view.online.conn.send({ type: 'market_notice',
          action: 'expired', listing: publicListing(l) });
      }
      logEconomy({ kind: 'market_expire', seller: l.seller, item: l.item, qty: l.qty });
    }
  }
  function handleMarket(player, msg) {
    const a = accountOf(player);
    if (!a) return econReject(player, 'need_account');
    const me = player.usernameLower;
    expireListings();
    if (msg.type === 'market_list') {
      const pageSize = Math.min(Math.max(msg.pageSize | 0 || 20, 1), 50);
      const page = Math.max(msg.page | 0 || 0, 0);
      let all = [...world.listings.values()].filter(l => l.status === 'active');
      if (msg.mine) all = all.filter(l => l.seller === me);
      if (msg.item && TRADE_ITEM_IDS.includes(msg.item)) all = all.filter(l => l.item === msg.item);
      all.sort((x, y) => x.price - y.price || x.createdAt - y.createdAt);
      const total = all.length;
      return player.conn.send({ type: 'market_list_result', total, page, pageSize,
        feeRate: MARKET_FEE_RATE,
        listings: all.slice(page * pageSize, page * pageSize + pageSize).map(publicListing) });
    }
    if (msg.type === 'market_create') {
      const item = String(msg.item || '');
      const side = msg.side === 'buy' ? 'buy' : 'sell'; // buy=求购（托管豆币）
      if (!TRADE_ITEM_IDS.includes(item)) return econReject(player, 'unknown_item');
      if (!validQty(msg.qty)) return econReject(player, 'bad_qty');
      if (!Number.isInteger(msg.price) || msg.price < 1 || msg.price > COIN_MAX)
        return econReject(player, 'bad_price');
      const dur = MARKET_DURATIONS_MS.includes(msg.durationMs) ? msg.durationMs : MARKET_DURATIONS_MS[1];
      const mine = [...world.listings.values()]
        .filter(l => l.seller === me && l.status === 'active').length;
      if (mine >= MARKET_MAX_LISTINGS_PER_USER) return econReject(player, 'too_many_listings');
      let gearDurs = null;
      if (side === 'buy') {
        const escrow = msg.price * msg.qty;
        if (!Number.isSafeInteger(escrow) || escrow > COIN_MAX)
          return econReject(player, 'bad_price');
        if (player.coins < escrow) return econReject(player, 'not_enough_coins');
        player.coins = roundCoins(player.coins - escrow); // 求购托管豆币
      } else {
        if (itemCount(player, item) < msg.qty) return econReject(player, 'not_enough_item');
        gearDurs = addItemTo(player, item, -msg.qty); // 托管扣除（渔具记耐久）
      }
      const listing = { id: 'm' + (world.nextListingSeq++), seller: me, item, side,
        qty: msg.qty, price: msg.price, gearDurs, createdAt: Date.now(),
        expiresAt: Date.now() + dur, status: 'active' };
      world.listings.set(listing.id, listing);
      logEconomy({ kind: 'market_create', seller: me, item, side, qty: msg.qty, price: msg.price });
      player.conn.send({ type: 'market_result', action: 'create', listing: publicListing(listing) });
      pushInventory(player); saveDataNow();
      return;
    }
    if (msg.type === 'market_cancel') {
      const l = world.listings.get(String(msg.listingId || ''));
      if (!l || l.status !== 'active') return econReject(player, 'listing_gone');
      if (l.seller !== me) return econReject(player, 'not_seller');
      world.listings.delete(l.id);
      refundListing(l);
      logEconomy({ kind: 'market_cancel', seller: me, item: l.item, qty: l.qty });
      player.conn.send({ type: 'market_result', action: 'cancel', listing: publicListing(l) });
      pushInventory(player); saveDataNow();
      return;
    }
    if (msg.type === 'market_buy') {
      const l = world.listings.get(String(msg.listingId || ''));
      if (!l || l.status !== 'active') return econReject(player, 'listing_gone');
      if (l.seller === me) return econReject(player, 'own_listing');
      if (l.side === 'buy') return econReject(player, 'is_buy_order');
      const qty = msg.qty === undefined ? l.qty : msg.qty;
      if (!validQty(qty) || qty > l.qty) return econReject(player, 'bad_qty');
      const total = l.price * qty;
      if (!Number.isSafeInteger(total) || total > COIN_MAX) return econReject(player, 'bad_price');
      if (player.coins < total) return econReject(player, 'not_enough_coins');
      if (itemCount(player, l.item) + qty > ITEM_MAX) return econReject(player, 'item_overflow');
      // 原子成交（同步执行）：并发购买同一挂单只成一单，后到者 listing_gone/bad_qty
      const fee = Math.ceil(total * MARKET_FEE_RATE);
      const sellerGain = total - fee;
      const sellerView = accountInvView(l.seller);
      if (!sellerView) return econReject(player, 'listing_gone');
      if (roundCoins(sellerView.coinsObj.coins) + sellerGain > COIN_MAX)
        return econReject(player, 'coin_overflow');
      player.coins = roundCoins(player.coins - total);
      const boughtDurs = Array.isArray(l.gearDurs)
        ? l.gearDurs.splice(0, qty) : null; // 渔具耐久随挂单转移
      addItemTo(player, l.item, qty, boughtDurs);
      sellerView.coinsObj.coins = roundCoins(sellerView.coinsObj.coins + sellerGain);
      l.qty -= qty;
      const soldOut = l.qty <= 0;
      if (soldOut) world.listings.delete(l.id);
      logEconomy({ kind: 'market_buy', buyer: me, seller: l.seller, item: l.item,
        qty, price: l.price, total, fee });
      player.conn.send({ type: 'market_result', action: 'buy', listing: publicListing(l),
        qty, total, fee });
      pushInventory(player);
      if (sellerView.online) {
        sellerView.online.conn.send({ type: 'market_notice', action: 'sold',
          listing: publicListing(l), qty, total, fee, gain: sellerGain,
          buyer: player.username });
        pushInventory(sellerView.online);
      }
      syncAccountCoins(me); syncAccountCoins(l.seller);
      saveDataNow();
      log(`[maodou] 交易行成交 ${l.item}×${qty} ${total}豆币（手续费${fee}）${l.seller} -> ${me}`);
      return;
    }
    if (msg.type === 'market_sell_to') { // 向求购单出售（托管豆币结算）
      const l = world.listings.get(String(msg.listingId || ''));
      if (!l || l.status !== 'active') return econReject(player, 'listing_gone');
      if (l.side !== 'buy') return econReject(player, 'not_buy_order');
      if (l.seller === me) return econReject(player, 'own_listing');
      const qty = msg.qty === undefined ? l.qty : msg.qty;
      if (!validQty(qty) || qty > l.qty) return econReject(player, 'bad_qty');
      if (itemCount(player, l.item) < qty) return econReject(player, 'not_enough_item');
      const buyerView = accountInvView(l.seller);
      if (!buyerView) return econReject(player, 'listing_gone');
      if (itemCount(buyerView.inv, l.item) + qty > ITEM_MAX)
        return econReject(player, 'item_overflow');
      const total = l.price * qty;
      const fee = Math.ceil(total * MARKET_FEE_RATE);
      const gain = total - fee;
      if (roundCoins(player.coins) + gain > COIN_MAX)
        return econReject(player, 'coin_overflow');
      const durs = addItemTo(player, l.item, -qty);
      addItemTo(buyerView.inv, l.item, qty, durs);
      player.coins = roundCoins(player.coins + gain);
      l.qty -= qty;
      if (l.qty <= 0) world.listings.delete(l.id);
      logEconomy({ kind: 'market_sell_to', seller: me, buyer: l.seller,
        item: l.item, qty, price: l.price, total, fee });
      player.conn.send({ type: 'market_result', action: 'sell_to',
        listing: publicListing(l), qty, total, fee, gain });
      pushInventory(player);
      if (buyerView.online) {
        buyerView.online.conn.send({ type: 'market_notice', action: 'fulfilled',
          listing: publicListing(l), qty, total, fee, seller: player.username });
        pushInventory(buyerView.online);
      }
      syncAccountCoins(me); syncAccountCoins(l.seller);
      saveDataNow();
      log(`[maodou] 求购成交 ${l.item}×${qty} ${total}豆币（手续费${fee}）${me} -> ${l.seller}`);
    }
  }


  /* ---- 烹饪：服务端计时单锅，开始扣料、到时自动入包；eat 给 buff ---- */
  function nearCookStation(player) {
    if (Math.hypot(player.x - COOK_STATION.x, player.z - COOK_STATION.z) <= COOK_STATION.range)
      return true;
    expirePlots();
    for (const [pid, lease] of world.plots) { // 任意地块篝火旁可烹饪
      const plot = PLOT_BY_ID.get(pid); if (!plot) continue;
      for (const b of lease.buildings || []) {
        if (b.type !== 'campfire') continue;
        const cx = plot.x - plot.size / 2 + (b.gx + 0.5) * PLOT_CELL;
        const cz = plot.z - plot.size / 2 + (b.gz + 0.5) * PLOT_CELL;
        if (Math.hypot(player.x - cx, player.z - cz) <= CAMPFIRE_COOK_RANGE)
          return true;
      }
    }
    return false;
  }
  function cookStateMsg(player) {
    const sf = currentSeasonFestival();
    return { type: 'cook_state', cookRecipes: COOK_RECIPES,
      cookStation: COOK_STATION, campfireCookRange: CAMPFIRE_COOK_RANGE,
      cooking: player.cooking || null, buff: publicBuff(player.buff),
      season: sf.season, festival: sf.festival,
      seasonCropFactors: seasonCropFactors(sf.season),
      festivalTask: festivalTaskFor(player),
      serverTime: Date.now() };
  }
  function handleCook(player, msg) {
    const recipeId = String(msg.recipeId || '');
    const reject = (reason, extra = {}) => player.conn.send(
      { type: 'cook_rejected', recipeId, reason, ...extra });
    const def = COOK_RECIPES[recipeId];
    if (!def) return reject('unknown_recipe');
    if (def.festival && currentSeasonFestival().festival !== def.festival)
      return reject('festival_only', { festival: def.festival,
        currentFestival: currentSeasonFestival().festival }); // 节日限定，显眼拒绝
    if (player.busId) return reject('on_bus');
    if (player.cooking) return reject('already_cooking',
      { cooking: player.cooking });
    if (!nearCookStation(player)) return reject('too_far');
    const missing = {};
    for (const [item, qty] of Object.entries(def.mats))
      if (itemCount(player, item) < qty) missing[item] = qty - itemCount(player, item);
    if (Object.keys(missing).length)
      return reject('not_enough_materials', { missing });
    if (itemCount(player, recipeId) >= ITEM_MAX) return reject('item_overflow');
    for (const [item, qty] of Object.entries(def.mats))
      addItemTo(player, item, -qty); // 开始即扣料（原子，防刷）
    const now = Date.now();
    const cookMs = Math.max(1, Math.round(def.cookMs * (cookScale > 0 ? cookScale : 1)));
    player.cooking = { recipeId, startedAt: now, finishAt: now + cookMs };
    player.conn.send({ type: 'cook_started', recipeId, startedAt: now,
      finishAt: player.cooking.finishAt, cookMs, serverTime: now });
    pushInventory(player); // 材料已扣，同步背包+落盘（含 cooking）
  }
  function finishCooking(player, now = Date.now()) {
    if (!player.cooking || now < player.cooking.finishAt) return false;
    const recipeId = player.cooking.recipeId;
    player.cooking = null;
    addItemTo(player, recipeId, 1); // 成品自动入包
    festivalTaskOnCookDone(player, recipeId); // 节日食谱完成 -> 任务可领
    player.conn.send({ type: 'cook_done', recipeId, item: recipeId, qty: 1,
      festivalTask: festivalTaskFor(player) });
    pushInventory(player);
    return true;
  }
  function handleEat(player, msg) {
    const item = String(msg.item || '');
    const reject = reason => player.conn.send(
      { type: 'eat_rejected', item, reason });
    const def = COOK_RECIPES[item];
    if (!def) return reject('not_food');
    if (player.busId) return reject('on_bus');
    if (itemCount(player, item) < 1) return reject('not_enough_item');
    addItemTo(player, item, -1);
    const now = Date.now();
    player.buff = { foodId: item, kind: def.buff.kind, mul: def.buff.mul,
      until: now + def.buff.durMs }; // 不叠加：新 buff 覆盖旧 buff
    player.conn.send({ type: 'eat_result', item, buff: publicBuff(player.buff),
      serverTime: now });
    broadcast({ type: 'player_buff', id: player.id,
      buff: publicBuff(player.buff) }, player.id); // 广播状态给其他人
    pushInventory(player);
  }

  /* ---- 工作台合成：距离/材料服务端校验，扣料后工具耐久覆盖为 100 ---- */
  function handleCraft(player, msg) {
    const reject = reason => player.conn.send(
      { type: 'craft_rejected', recipe: msg.recipe ?? null, reason });
    if (Math.hypot(player.x - WORKBENCH.x, player.z - WORKBENCH.z) > WORKBENCH.range)
      return reject('too_far');
    const haveMat = k => k === 'wood' ? player.wood : (player.ores[k] | 0);
    const payMat = cost => {
      for (const [k, v] of Object.entries(cost))
        if (haveMat(k) < v) return false;
      for (const [k, v] of Object.entries(cost)) {
        if (k === 'wood') player.wood -= v; else player.ores[k] -= v;
      }
      return true;
    };
    // 渔具修理：recipe = repair_<gearId>，恢复耐久最低的一件至满
    if (typeof msg.recipe === 'string' && msg.recipe.startsWith('repair_')) {
      const gearId = msg.recipe.slice(7);
      const def = FISH_GEAR[gearId];
      if (!def) return reject('unknown_recipe');
      const arr = player.gear && player.gear[gearId] || [];
      if (!arr.length) return reject('no_tool');
      if (Math.min(...arr) >= TOOL_DURABILITY) return reject('already_full');
      if (!payMat(REPAIR_COSTS[def.tier])) return reject('not_enough_materials');
      let idx = 0;
      for (let i = 1; i < arr.length; i++) if (arr[i] < arr[idx]) idx = i;
      arr[idx] = TOOL_DURABILITY;
      player.conn.send({ type: 'craft_result', recipe: msg.recipe, repaired: gearId,
        tools: sanitizeTools(player.tools), gear: sanitizeGear(player.gear) });
      player.conn.send({ type: 'inventory', ...publicInventory(player) });
      persistPlayer(player);
      questOnEvent(player, 'craft');
      return;
    }
    const recipe = RECIPES[msg.recipe];
    if (!recipe) return reject('unknown_recipe');
    if (!payMat(recipe)) return reject('not_enough_materials');
    if (GEAR_IDS.includes(msg.recipe)) { // 渔具：新增一件满耐久实例
      if (!player.gear) player.gear = sanitizeGear(null);
      player.gear[msg.recipe].push(TOOL_DURABILITY);
    } else {
      player.tools[msg.recipe] = TOOL_DURABILITY; // 石斧/石镐覆盖耐久，材料照扣
    }
    player.conn.send({ type: 'craft_result', recipe: msg.recipe,
      tools: sanitizeTools(player.tools), gear: sanitizeGear(player.gear) });
    player.conn.send({ type: 'inventory', ...publicInventory(player) });
    persistPlayer(player); // 账号落盘；访客无账号只记账
    broadcast({ type: 'player_tools', id: player.id, tools: toolsSummary(player) });
    questOnEvent(player, 'craft'); // 六期主线合成进度
  }


  /* ---- 五期：租地盖房（服务端权威；访客 need_account） ---- */
  function publicPlot(plot) {
    const lease = world.plots.get(plot.id);
    return { id:plot.id, n:plot.n, x:plot.x, z:plot.z, size:plot.size,
      owner:lease?lease.ownerLower:null,
      ownerName:lease?lease.ownerName:null,
      uid:lease?(lease.uid??null):null,
      name:lease?(lease.name??null):null, // 地块名（反馈包，未命名为 null）
      rentedAt:lease?lease.rentedAt:null,
      expiresAt:lease?lease.expiresAt:null,
      buildings:lease?lease.buildings.map(b=>({...b})):[] };
  }
  /* ---- 反馈包：房屋打包模型（账号 a.houseModels 持久化） ----
     退租/到期时整栋建筑打包进主人模型包，可整栋摆到新地块（可旋转）
     或拆解返还一半材料。模型 buildings 只存 {type,gx,gz,rot,level}。 */
  function ensureHouseModels(a) {
    if (!Array.isArray(a.houseModels)) a.houseModels = [];
    a.houseModels = a.houseModels.filter(hm => hm && typeof hm.id === 'string')
      .map(hm => ({ id:hm.id,
        name:String(hm.name || '房屋').slice(0, 24),
        createdAt:finite(hm.createdAt) ? hm.createdAt : Date.now(),
        fromPlot:typeof hm.fromPlot === 'string' ? hm.fromPlot : null,
        buildings:(Array.isArray(hm.buildings) ? hm.buildings : [])
          .filter(b => b && BUILD_PIECES[b.type] &&
            [b.gx, b.gz].every(v => Number.isInteger(v) && v >= 0 && v < PLOT_GRID))
          .map(b => ({ type:b.type, gx:b.gx, gz:b.gz,
            rot:Number.isInteger(b.rot) ? ((b.rot % 4) + 4) % 4 : 0,
            level:b.level === 1 ? 1 : 0 })) }));
    return a.houseModels;
  }
  function publicHouseModels(a) {
    if (!a) return [];
    return ensureHouseModels(a).map(hm => ({ ...hm,
      buildings:hm.buildings.map(b => ({ ...b })) }));
  }
  // 整栋打包：建筑非空才打包；在线主人收 land_notice。返回模型或 null。
  function packHouse(plot, lease, reason) {
    if (!lease.buildings.length) return null;
    const owner = world.accounts.get(lease.ownerLower);
    if (!owner) return null;
    const model = { id:'house-' + (world.nextHouseSeq++),
      name:lease.name || `${plot.n}号地房屋`,
      createdAt:Date.now(), fromPlot:plot.id,
      buildings:lease.buildings.map(b => ({ type:b.type, gx:b.gx, gz:b.gz,
        rot:b.rot, level:b.level })) };
    ensureHouseModels(owner).push(model);
    const on = onlineByUsername.get(lease.ownerLower);
    if (on) on.conn.send({ type:'land_notice', action:'house_packed',
      houseModel:{ ...model, buildings:model.buildings.map(b => ({ ...b })) },
      houseModels:publicHouseModels(owner), plotId:plot.id, reason });
    return model;
  }
  // 8×8 网格整栋旋转：rot 每 +1 绕地块中心转 90°（与客户端 rotation.y 同向），
  // (gx,gz) -> (gz, 7-gx)，建筑自身 rot 同步 +1（mod 4）。
  function rotateBuilding(b, rot) {
    let { gx, gz } = b;
    for (let i = 0; i < rot; i++) { const t = gx; gx = gz; gz = PLOT_GRID - 1 - t; }
    return { type:b.type, gx, gz, rot:(b.rot + rot) % 4, level:b.level };
  }
  function landSnapshot(account = null) {
    return { rentCoins:plotRentCoins, rentMs:plotRentMs, rentDays:plotRentMs/86400000,
      plotSize:PLOT_SIZE, cell:PLOT_CELL, grid:PLOT_GRID,
      maxBuildings:plotMaxBuildings,
      pieces:Object.fromEntries(BUILD_PIECE_IDS.map(id=>[id,
        { group:BUILD_PIECES[id].group, cost:{...BUILD_PIECES[id].cost} }])),
      plots:PLOTS.map(publicPlot),
      houseModels:account ? publicHouseModels(account) : [] }; // 本人模型包
  }
  function expirePlots(now = Date.now()) {
    let changed = false;
    for (const [pid, lease] of [...world.plots.entries()]) {
      if (lease.expiresAt > now) continue;
      const plot = PLOT_BY_ID.get(pid);
      const packed = packHouse(plot, lease, 'expired'); // 到期整栋打包，不丢建筑
      world.plots.delete(pid); changed = true; // 到期释放，不退租金
      if (clearFarm(pid)) broadcastFarm(); // 到期清田
      if (clearRanch(pid)) broadcastRanch(); // 到期清养殖（动物不返还，界面明示）
      broadcast({ type:'plot_update', action:'expired',
        plot:publicPlot(plot), packedHouseId:packed ? packed.id : null });
      log(`[maodou] 地块 ${pid} 到期释放（原主人 ${lease.ownerLower}` +
        (packed ? `，房屋打包为 ${packed.id}` : '，无建筑') + '）');
    }
    if (changed) saveDataNow();
    return changed;
  }
  function myPlotId(usernameLower) {
    for (const [pid, lease] of world.plots)
      if (lease.ownerLower === usernameLower) return pid;
    return null;
  }
  function canBuildOn(player, lease) {
    if (!lease || !player.usernameLower) return false;
    if (lease.ownerLower === player.usernameLower) return true;
    const ownerAcc = world.accounts.get(lease.ownerLower);
    return !!(ownerAcc && ownerAcc.teamId && player.teamId &&
      player.teamId === ownerAcc.teamId); // 同队队友可建/拆
  }
  function handleLand(player, msg) {
    const reject = reason => player.conn.send(
      { type:'land_rejected', action:msg.type, plotId:msg.plotId||null, reason });
    const a = accountOf(player);
    if (!a) return reject('need_account');
    expirePlots();
    const me = player.usernameLower;
    // 反馈包：拆解房屋模型无 plotId，特判（返还一半材料进自己背包）
    if (msg.type === 'plot_dismantle_house') {
      const models = ensureHouseModels(a);
      const idx = models.findIndex(hm => hm.id === String(msg.houseId || ''));
      if (idx < 0) return reject('house_not_found');
      const [model] = models.splice(idx, 1);
      let wood = 0, stone = 0;
      for (const b of model.buildings) {
        const cost = BUILD_PIECES[b.type].cost;
        wood += Math.floor((cost.wood | 0) / 2);
        stone += Math.floor((cost.stone | 0) / 2);
      }
      const refund = {
        wood:Math.max(0, Math.min(wood, ITEM_MAX - (player.wood | 0))),
        stone:Math.max(0, Math.min(stone, ITEM_MAX - (player.ores.stone | 0))) };
      player.wood += refund.wood; player.ores.stone += refund.stone;
      pushInventory(player); persistPlayer(player);
      player.conn.send({ type:'land_result', action:'dismantle_house',
        houseId:model.id, refund, houseModels:publicHouseModels(a) });
      saveDataNow();
      log(`[maodou] ${me} 拆解房屋模型 ${model.id}，返还木${refund.wood}石${refund.stone}`);
      return;
    }
    const plot = PLOT_BY_ID.get(String(msg.plotId || ''));
    if (!plot) return reject('unknown_plot');
    const lease = world.plots.get(plot.id);
    const near = range => plotRectDist(player.x, player.z, plot) <= range;
    const done = (action, extra = {}, broadcastExtra = {}) => {
      broadcast({ type:'plot_update', action, plot:publicPlot(plot), by:me,
        ...broadcastExtra });
      player.conn.send({ type:'land_result', action, plot:publicPlot(plot), ...extra });
      saveDataNow();
      questOnEvent(player, 'land'); // 六期主线租地/盖房进度
    };
    if (msg.type === 'plot_rent') {
      if (lease) return reject('plot_taken');
      if (myPlotId(me)) return reject('already_have_plot'); // 一人限租 1 块
      if (!near(PLOT_RENT_RANGE)) return reject('too_far');
      if (player.coins < plotRentCoins) return reject('not_enough_coins');
      player.coins = roundCoins(player.coins - plotRentCoins);
      world.plots.set(plot.id, { ownerLower:me, ownerName:a.displayName,
        uid:a.uid ?? null, name:null, rentedAt:Date.now(),
        expiresAt:Date.now() + plotRentMs, buildings:[] });
      logEconomy({ kind:'plot_rent', user:me, plot:plot.id, coins:plotRentCoins });
      pushInventory(player); persistPlayer(player);
      log(`[maodou] ${me} 租下地块 ${plot.id}（${plotRentCoins} 豆币）`);
      return done('rent');
    }
    if (msg.type === 'plot_renew') {
      if (!lease) return reject('plot_free');
      if (lease.ownerLower !== me) return reject('not_owner');
      if (!near(PLOT_RENT_RANGE)) return reject('too_far');
      if (lease.expiresAt + plotRentMs > Date.now() + PLOT_MAX_AHEAD_MS)
        return reject('renew_too_far_ahead');
      if (player.coins < plotRentCoins) return reject('not_enough_coins');
      player.coins = roundCoins(player.coins - plotRentCoins);
      lease.expiresAt += plotRentMs;
      logEconomy({ kind:'plot_renew', user:me, plot:plot.id, coins:plotRentCoins });
      pushInventory(player); persistPlayer(player);
      return done('renew');
    }
    if (msg.type === 'plot_release') {
      if (!lease) return reject('plot_free');
      if (lease.ownerLower !== me) return reject('not_owner');
      if (!near(PLOT_RENT_RANGE)) return reject('too_far');
      const packed = packHouse(plot, lease, 'released'); // 整栋打包进模型包
      world.plots.delete(plot.id); // 提前退租不退租金（界面明示）
      if (clearFarm(plot.id)) broadcastFarm(); // 释放清田
      if (clearRanch(plot.id)) broadcastRanch(); // 释放清养殖（动物不返还，界面明示）
      logEconomy({ kind:'plot_release', user:me, plot:plot.id });
      return done('release',
        { packedHouseId:packed ? packed.id : null,
          houseModels:publicHouseModels(a) },
        { packedHouseId:packed ? packed.id : null });
    }
    if (msg.type === 'plot_rename') {
      if (!lease) return reject('plot_free');
      if (lease.ownerLower !== me) return reject('not_owner');
      if (!near(PLOT_RENT_RANGE)) return reject('too_far');
      const name = String(msg.name || '').replace(/\s+/g, ' ').trim();
      if (!name || [...name].length > 12 || /[\u0000-\u001f\u007f]/.test(name))
        return reject('bad_name');
      if (filterChat(name) !== name) return reject('bad_name'); // 敏感词
      const lower = name.toLowerCase();
      if (lease.name && lease.name.toLowerCase() === lower)
        return reject('same_name');
      for (const [pid, other] of world.plots) {
        if (pid === plot.id) continue;
        if (other.name && other.name.toLowerCase() === lower)
          return reject('name_taken'); // 与其他已租地块重名（大小写不敏感）
      }
      lease.name = name;
      log(`[maodou] ${me} 地块 ${plot.id} 改名为「${name}」`);
      return done('rename');
    }
    if (msg.type === 'plot_place_house') {
      if (!lease) return reject('plot_free');
      if (lease.ownerLower !== me) return reject('not_owner'); // 仅主人（队友不可）
      if (!near(PLOT_BUILD_RANGE)) return reject('too_far');
      if (lease.buildings.length) return reject('occupied'); // 地块须空
      const models = ensureHouseModels(a);
      const idx = models.findIndex(hm => hm.id === String(msg.houseId || ''));
      if (idx < 0) return reject('house_not_found');
      const rot = msg.rot === undefined ? 0 : msg.rot;
      if (!Number.isInteger(rot) || rot < 0 || rot > 3)
        return reject('bad_orientation');
      const model = models[idx];
      if (model.buildings.length > plotMaxBuildings)
        return reject('too_many_buildings');
      models.splice(idx, 1); // 模型从包移除，建筑落到地块（新 building id）
      lease.buildings = model.buildings.map(b => ({
        id:'b' + (world.nextBuildingSeq++), ...rotateBuilding(b, rot), by:me }));
      log(`[maodou] ${me} 整栋摆出房屋 ${model.id} 到 ${plot.id}（rot=${rot}）`);
      return done('place_house',
        { houseId:model.id, houseModels:publicHouseModels(a) });
    }
    if (msg.type === 'build_place') {
      // 反馈包错误码顺序：未知件→空地→非主人→太远→越界→朝向→占用→上限→材料
      // （自己地块上的位置/朝向冲突绝不误报 not_owner）
      const piece = BUILD_PIECES[msg.piece];
      if (!piece) return reject('unknown_piece');
      if (!lease) return reject('plot_free');
      if (!canBuildOn(player, lease)) return reject('not_owner');
      if (!near(PLOT_BUILD_RANGE)) return reject('too_far');
      const { gx, gz } = msg;
      if (![gx,gz].every(v=>Number.isInteger(v)&&v>=0&&v<PLOT_GRID))
        return reject('out_of_plot');
      const rot = msg.rot === undefined ? 0 : msg.rot; // 缺省 0（兼容旧客户端）
      if (!Number.isInteger(rot) || rot < 0 || rot > 3)
        return reject('bad_orientation');
      const level = (piece.group==='structure'||piece.group==='top') && msg.level===1 ? 1 : 0;
      const clash = lease.buildings.some(b => b.gx===gx && b.gz===gz &&
        b.level===level && BUILD_PIECES[b.type].group===piece.group);
      if (clash) return reject('cell_occupied');
      if (lease.buildings.length >= plotMaxBuildings) return reject('too_many_buildings');
      const costWood = piece.cost.wood|0, costStone = piece.cost.stone|0;
      if (player.wood < costWood || (player.ores.stone|0) < costStone)
        return reject('not_enough_materials');
      player.wood -= costWood; player.ores.stone -= costStone;
      const building = { id:'b'+(world.nextBuildingSeq++), type:msg.piece,
        gx, gz, rot, level, by:me };
      lease.buildings.push(building);
      pushInventory(player); persistPlayer(player);
      return done('build', { building });
    }
    if (msg.type === 'build_remove') {
      if (!lease) return reject('plot_free');
      if (!canBuildOn(player, lease)) return reject('not_owner');
      if (!near(PLOT_BUILD_RANGE)) return reject('too_far');
      const idx = lease.buildings.findIndex(b => b.id === String(msg.buildingId||''));
      if (idx < 0) return reject('unknown_building');
      const [removed] = lease.buildings.splice(idx, 1);
      const cost = BUILD_PIECES[removed.type].cost;
      const refund = { wood:Math.floor((cost.wood|0)/2),
                       stone:Math.floor((cost.stone|0)/2) };
      // 返还一半材料给地块主人（队友拆也不进自己口袋，防搬空）
      const view = accountInvView(lease.ownerLower);
      if (view) {
        if (!view.inv.ores) view.inv.ores = {};
        view.inv.wood = Math.min(ITEM_MAX, (view.inv.wood|0) + refund.wood);
        view.inv.ores.stone = Math.min(ITEM_MAX, (view.inv.ores.stone|0) + refund.stone);
        if (view.online) { pushInventory(view.online); persistPlayer(view.online); }
      }
      return done('demolish', { building:removed, refund });
    }
    return reject('unknown_action');
  }


  /* ---- 六期：NPC任务（服务端权威；访客 need_account） ----
     状态存账号 a.quests={active:{qid:{acceptedAt,counters,visited}},
     done:{qid:ts},dailyDone:{qid:ts},dailyKey}，随账号持久化。
     进度以服务端背包/地块/位置为准，交付时复检并扣物品。 */
  function ensureQuests(a) {
    if (!a.quests || typeof a.quests !== 'object') a.quests = freshQuestState();
    const q = a.quests;
    if (!q.active || typeof q.active !== 'object') q.active = {};
    if (!q.done || typeof q.done !== 'object') q.done = {};
    if (!q.dailyDone || typeof q.dailyDone !== 'object') q.dailyDone = {};
    const key = dailyKeyNow();
    if (q.dailyKey !== key) { q.dailyKey = key; q.dailyDone = {}; } // 日常重置
    // 清理未知任务 id（版本变更防坏数据）
    for (const id of Object.keys(q.active)) if (!QUEST_BY_ID.has(id)) delete q.active[id];
    return q;
  }
  function questStateMsg(player) {
    const a = accountOf(player);
    if (!a) return { type:'quest_state', quests:null, npcs:NPCS };
    const q = ensureQuests(a);
    return { type:'quest_state', npcs:NPCS,
      quests:{ active:q.active, done:Object.keys(q.done),
               dailyDone:Object.keys(q.dailyDone), dailyKey:q.dailyKey } };
  }
  function pushQuestState(player) { if (player) player.conn.send(questStateMsg(player)); }
  function questTargetPos(def) { // 目标点（visit/talk），其余 null
    if (def.obj.type === 'visit') return { x:def.obj.x, z:def.obj.z, r:def.obj.r || 8 };
    if (def.obj.type === 'talk') {
      const npc = NPC_BY_ID.get(def.obj.npc); if (!npc) return null;
      const pos = npcPosAt(npc, Date.now(), dayMs, world.env.dayOffsetMs);
      return { x:pos.x, z:pos.z, r:QUEST_NPC_RANGE };
    }
    return null;
  }
  function questProgress(player, def, st) {
    const o = def.obj;
    switch (o.type) {
      case 'deliver': { const cur = itemCount(player, o.item);
        return { cur:Math.min(cur, o.qty), need:o.qty, done:cur >= o.qty }; }
      case 'deliver_any_fish': {
        const cur = FISH_SPECIES.reduce((sum,f)=>sum + (player.fish[f.id]|0), 0);
        return { cur:Math.min(cur, o.qty), need:o.qty, done:cur >= o.qty }; }
      case 'own_tool': { const has = player.tools[o.tool] > 0;
        return { cur:has?1:0, need:1, done:has }; }
      case 'sell_count': { const cur = (st && st.counters && st.counters.sell)|0;
        return { cur:Math.min(cur, o.qty), need:o.qty, done:cur >= o.qty }; }
      case 'rent_plot': { const has = !!myPlotId(player.usernameLower);
        return { cur:has?1:0, need:1, done:has }; }
      case 'build_count': {
        const pid = myPlotId(player.usernameLower);
        const lease = pid ? world.plots.get(pid) : null;
        const cur = lease ? lease.buildings.length : 0;
        return { cur:Math.min(cur, o.qty), need:o.qty, done:cur >= o.qty }; }
      case 'visit': case 'talk': {
        const tp = questTargetPos(def);
        const near = tp && Math.hypot(player.x - tp.x, player.z - tp.z) <= tp.r;
        const done = !!(st && st.visited) || !!near;
        return { cur:done?1:0, need:1, done }; }
      case 'social': {
        const a = accountOf(player);
        const team = player.teamId ? world.teams.get(player.teamId) : null;
        const done = !!((a && (a.friends||[]).length >= 1) ||
                        (team && team.members.length >= 2));
        return { cur:done?1:0, need:1, done }; }
      default: return { cur:0, need:1, done:false };
    }
  }
  // 移动时检查 visit/talk 到达（服务端判距），到达即记 visited 并推送
  function questOnMove(player) {
    const a = accountOf(player); if (!a) return;
    const q = ensureQuests(a);
    let changed = false;
    for (const [qid, st] of Object.entries(q.active)) {
      const def = QUEST_BY_ID.get(qid);
      if (!def || st.visited) continue;
      if (def.obj.type !== 'visit' && def.obj.type !== 'talk') continue;
      const tp = questTargetPos(def);
      if (tp && Math.hypot(player.x - tp.x, player.z - tp.z) <= tp.r) {
        st.visited = true; changed = true;
      }
    }
    if (changed) { saveData(); pushQuestState(player); }
  }
  function questOnEvent(player, event) { // sell/craft/rent/build/social 等进度事件推送
    const a = accountOf(player); if (!a) return;
    const q = ensureQuests(a);
    let changed = false;
    for (const [qid, st] of Object.entries(q.active)) {
      const def = QUEST_BY_ID.get(qid); if (!def) continue;
      if (event === 'sell' && def.obj.type === 'sell_count') {
        st.counters = st.counters || {};
        st.counters.sell = (st.counters.sell|0) + 1; changed = true;
      }
    }
    if (changed) saveData();
    pushQuestState(player); // 进度变化推送（客户端据此刷新追踪条）
  }
  function handleQuest(player, msg) {
    const reject = reason => player.conn.send(
      { type:'quest_rejected', action:msg.type, questId:msg.questId || null, reason });
    const a = accountOf(player);
    if (!a) return reject('need_account'); // 访客可看对话，接任务需账号
    const q = ensureQuests(a);
    if (msg.type === 'quest_list') return pushQuestState(player);
    const def = QUEST_BY_ID.get(String(msg.questId || ''));
    if (!def) return reject('unknown_quest');
    const giver = NPC_BY_ID.get(def.giver);
    const nearGiver = () => { const pos = npcPosAt(giver, Date.now(), dayMs, world.env.dayOffsetMs);
      return Math.hypot(player.x - pos.x, player.z - pos.z) <= QUEST_NPC_RANGE; };
    if (msg.type === 'quest_accept') {
      if (q.active[def.id]) return reject('already_active');
      if (def.kind === 'daily') { if (q.dailyDone[def.id]) return reject('daily_done'); }
      else if (q.done[def.id]) return reject('already_done');
      if (def.kind === 'main') { // 主线须按链顺序（自动接续，手动接只许当前环）
        const idx = MAIN_CHAIN.indexOf(def.id);
        if (idx > 0 && !q.done[MAIN_CHAIN[idx-1]]) return reject('locked');
      }
      if (!nearGiver()) return reject('too_far');
      q.active[def.id] = { acceptedAt:Date.now(), counters:{}, visited:false };
      questOnMove(player); // 接取时已在目标点则直接记到达
      saveDataNow();
      player.conn.send({ type:'quest_result', action:'accept', questId:def.id });
      return pushQuestState(player);
    }
    if (msg.type === 'quest_abandon') {
      if (def.kind === 'main') return reject('main_cannot_abandon');
      if (!q.active[def.id]) return reject('not_active');
      delete q.active[def.id]; saveDataNow();
      player.conn.send({ type:'quest_result', action:'abandon', questId:def.id });
      return pushQuestState(player);
    }
    if (msg.type === 'quest_turnin') {
      const st = q.active[def.id];
      if (!st) return reject('not_active'); // 重复交付在此被拒
      if (!nearGiver()) return reject('too_far');
      const prog = questProgress(player, def, st);
      if (!prog.done) return reject('not_ready');
      // 交付扣物品（复检后原子扣除）
      const o = def.obj;
      if (o.type === 'deliver') {
        if (itemCount(player, o.item) < o.qty) return reject('not_ready');
        addItemTo(player, o.item, -o.qty);
      } else if (o.type === 'deliver_any_fish') {
        let left = o.qty;
        for (const f of FISH_SPECIES) { // 先扣常见鱼，珍稀留给玩家
          const take = Math.min(left, player.fish[f.id]|0);
          player.fish[f.id] -= take; left -= take;
          if (!left) break;
        }
        if (left > 0) return reject('not_ready');
      }
      // 发奖（豆币封顶、物资封顶）
      const reward = def.reward || {};
      const coinsGain = Math.max(0, Math.min(reward.coins|0, COIN_MAX - roundCoins(player.coins)));
      player.coins = roundCoins(player.coins + coinsGain);
      const itemsGain = {};
      for (const [item, qty] of Object.entries(reward.items || {})) {
        if (!ITEM_IDS.includes(item)) continue;
        const give = Math.max(0, Math.min(qty|0, ITEM_MAX - itemCount(player, item)));
        if (give > 0) { addItemTo(player, item, give); itemsGain[item] = give; }
      }
      delete q.active[def.id];
      if (def.kind === 'daily') q.dailyDone[def.id] = Date.now();
      else q.done[def.id] = Date.now();
      // 主线自动接下一环
      let next = null;
      if (def.kind === 'main') {
        const idx = MAIN_CHAIN.indexOf(def.id);
        const nid = MAIN_CHAIN[idx+1];
        if (nid && !q.done[nid] && !q.active[nid]) {
          q.active[nid] = { acceptedAt:Date.now(), counters:{}, visited:false };
          next = nid;
        }
      }
      logEconomy({ kind:'quest_reward', user:player.usernameLower,
        quest:def.id, coins:coinsGain, items:itemsGain });
      pushInventory(player); persistPlayer(player); saveDataNow();
      player.conn.send({ type:'quest_result', action:'turnin', questId:def.id,
        reward:{ coins:coinsGain, items:itemsGain }, next });
      log(`[maodou] ${player.usernameLower} 完成任务 ${def.id}（+${coinsGain} 豆币）`);
      return pushQuestState(player);
    }
    return reject('unknown_action');
  }

  /* ---- 心愿任务 v1（服务端权威；访客 need_account） ----
     步骤目标复用任务类型；deliver 类回心愿 NPC 身边交付推进，
     visit/talk 类到达自动推进（wishOnMove）；3 步做完后 step=3 为告别，
     黄昏时段在 NPC 身边 wish_advance 完成送别：记 done、发称号、
     广播 player_title。送别后对该玩家不再出现（客户端据 done 隐藏）。 */
  function ensureWishes(a) {
    if (!a.wishes || typeof a.wishes !== 'object') a.wishes = freshWishState();
    const w = a.wishes;
    if (!w.active || typeof w.active !== 'object') w.active = {};
    if (!w.done || typeof w.done !== 'object') w.done = {};
    if (w.title !== 'ferryman') w.title = null;
    for (const id of Object.keys(w.active)) // 清理未知/坏数据
      if (!WISH_BY_ID.has(id) || !Number.isInteger(w.active[id].step) ||
          w.active[id].step < 0 || w.active[id].step > 3) delete w.active[id];
    for (const id of Object.keys(w.done)) if (!WISH_BY_ID.has(id)) delete w.done[id];
    return w;
  }
  function wishStateMsg(player) {
    const a = accountOf(player);
    if (!a) return { type:'wish_state', wishes:null, wishNpcs:WISH_NPCS };
    const w = ensureWishes(a);
    return { type:'wish_state', wishNpcs:WISH_NPCS,
      wishes:{ active:w.active, done:Object.keys(w.done), title:w.title } };
  }
  function pushWishState(player) { if (player) player.conn.send(wishStateMsg(player)); }
  function wishStepTarget(def, step) { // visit/talk 目标点，其余 null
    const st = def.steps[step]; if (!st) return null;
    const o = st.obj;
    if (o.type === 'visit') return { x:o.x, z:o.z, r:o.r || 8 };
    if (o.type === 'talk') {
      const npc = NPC_BY_ID.get(o.npc); if (!npc) return null;
      const pos = npcPosAt(npc, Date.now(), dayMs, world.env.dayOffsetMs);
      return { x:pos.x, z:pos.z, r:QUEST_NPC_RANGE };
    }
    return null;
  }
  function wishOnMove(player) { // visit/talk 步骤到达自动推进并推送
    const a = accountOf(player); if (!a) return;
    const w = ensureWishes(a);
    for (const [wid, st] of Object.entries(w.active)) {
      const def = WISH_BY_ID.get(wid); if (!def) continue;
      const tp = wishStepTarget(def, st.step); if (!tp) continue;
      if (Math.hypot(player.x - tp.x, player.z - tp.z) <= tp.r) {
        st.step += 1; saveDataNow();
        player.conn.send({ type:'wish_result', action:'step', wishId:wid,
          step:st.step, farewellReady: st.step >= def.steps.length });
        pushWishState(player);
      }
    }
  }
  function handleWish(player, msg) {
    const reject = reason => player.conn.send(
      { type:'wish_rejected', action:msg.type, wishId:msg.wishId || null, reason });
    const a = accountOf(player);
    if (!a) return reject('need_account'); // 访客可看，不可接
    const w = ensureWishes(a);
    if (msg.type === 'wish_list') return pushWishState(player);
    const def = WISH_BY_ID.get(String(msg.wishId || ''));
    if (!def) return reject('unknown_wish');
    const near = Math.hypot(player.x - def.x, player.z - def.z) <= WISH_RANGE;
    const visible = wishVisibleAt(Date.now(), dayMs, world.env.dayOffsetMs);
    if (msg.type === 'wish_accept') {
      if (w.done[def.id]) return reject('already_done'); // 已送别，不再出现
      if (w.active[def.id]) return reject('already_active');
      if (!visible) return reject('not_visible'); // 只在黄昏出现
      if (!near) return reject('too_far');
      w.active[def.id] = { step:0, acceptedAt:Date.now() };
      saveDataNow();
      player.conn.send({ type:'wish_result', action:'accept', wishId:def.id, step:0 });
      return pushWishState(player);
    }
    if (msg.type === 'wish_advance') {
      const st = w.active[def.id];
      if (!st) return reject(w.done[def.id] ? 'already_done' : 'not_active');
      if (!visible) return reject('not_visible');
      if (!near) return reject('too_far');
      if (st.step >= def.steps.length) { // 告别送别
        delete w.active[def.id];
        w.done[def.id] = Date.now();
        const firstTitle = w.title !== 'ferryman';
        w.title = 'ferryman'; refreshPlayerTitles(player);
        saveDataNow();
        if (firstTitle) broadcast({ type:'player_title', id:player.id,
          title:player.title, titles:[...player.titles] }, player.id);
        player.conn.send({ type:'wish_result', action:'farewell', wishId:def.id,
          title:'ferryman', firstTitle });
        log(`[maodou] ${player.usernameLower} 送别心愿 ${def.id}`);
        return pushWishState(player);
      }
      const o = def.steps[st.step].obj;
      if (o.type === 'deliver' || o.type === 'deliver_any_fish') {
        // 交付复检并扣除（与任务交付同规则：任意鱼先扣常见鱼）
        if (o.type === 'deliver') {
          if (itemCount(player, o.item) < o.qty) return reject('not_ready');
          addItemTo(player, o.item, -o.qty);
        } else {
          let left = o.qty;
          for (const f of FISH_SPECIES) {
            const take = Math.min(left, player.fish[f.id] | 0);
            player.fish[f.id] -= take; left -= take;
            if (!left) break;
          }
          if (left > 0) return reject('not_ready');
        }
        st.step += 1;
        pushInventory(player); persistPlayer(player); saveDataNow();
        player.conn.send({ type:'wish_result', action:'step', wishId:def.id,
          step:st.step, farewellReady: st.step >= def.steps.length });
        return pushWishState(player);
      }
      return reject('not_ready'); // visit/talk 步骤靠到达自动推进
    }
    return reject('unknown_action');
  }

  /* ---- GM 后台（名单只认环境变量 MAODOU_GM_USERS，访客/非GM一律 not_gm） ----
     审计落盘 data.gmAudit（封顶 500）；封禁复用现有 bannedUntil 机制；
     MAODOU_ADMIN_TOKEN 接口（handleAdmin）保留不变。 */
  // 网页版 GM 后台（admin.html）：auth_login/auth_token 后不发 hello 也可调 gm_*，
  // 以 conn.pendingAccount 为 GM 身份，不占游戏在线名额、不触发 already_online，
  // 可与游戏内同账号同时开。游戏内 GM 面板走 conn.player，同一套校验。
  function gmActor(conn) {
    if (conn.player && conn.player.usernameLower)
      return { username: conn.player.username,
        usernameLower: conn.player.usernameLower, name: conn.player.name,
        uid: conn.player.uid ?? null, player: conn.player };
    const a = conn.pendingAccount;
    if (a) return { username: a.username,
      usernameLower: a.username.toLowerCase(), name: a.displayName,
      uid: a.uid ?? null, player: null };
    return null;
  }
  function gmOnlineList() {
    return [...world.players.values()].map(pl => ({
      playerId: pl.id, uid: pl.uid ?? null, username: pl.username || null,
      name: pl.name, x: Math.round(pl.x * 10) / 10, z: Math.round(pl.z * 10) / 10,
      coins: pl.usernameLower ? roundCoins(pl.coins) : null,
      isGuest: !pl.usernameLower }));
  }
  function gmOverview() {
    expirePlots(); expireListings();
    const gt = gameTimeAt(Date.now(), dayMs, world.env.dayOffsetMs);
    return { online: world.players.size, accounts: world.accounts.size,
      plotsRented: world.plots.size, plotsTotal: PLOTS.length,
      listings: [...world.listings.values()]
        .filter(l => l.status === 'active').length,
      reportsOpen: world.reports.filter(r => !r.handled).length,
      reports: world.reports.length,
      serverTime: Date.now(), version: SERVER_VERSION,
      gameHour: gt.hour, gameMinute: gt.minute, env: envSnapshot() };
  }
  function gmAccountsList() {
    expirePlots();
    const plotOf = new Map();
    for (const [pid, lease] of world.plots) plotOf.set(lease.ownerLower, pid);
    return [...world.accounts.entries()].map(([un, a]) => {
      const on = onlineByUsername.get(un);
      const houseCount = Array.isArray(a.houseModels) ? a.houseModels.length : 0;
      return { uid: a.uid ?? null, username: a.username,
        displayName: a.displayName, createdAt: a.createdAt || null,
        lastSeenAt: a.lastSeenAt || null,
        coins: on ? roundCoins(on.coins) : roundCoins(a.coins),
        bannedUntil: a.bannedUntil || 0, online: !!on,
        email: a.email ?? null, phone: a.phone ?? null, // 反馈包：绑定信息
        houseModels: houseCount, houseModelCount: houseCount, // 房屋模型数量
        isGM: isGMUsername(a.username), plotId: plotOf.get(un) || null };
    }).sort((x, y) => (x.uid ?? 1e9) - (y.uid ?? 1e9));
  }
  function gmPlotsList() {
    expirePlots();
    return PLOTS.map(pl => {
      const lease = world.plots.get(pl.id);
      return { id: pl.id, n: pl.n, x: pl.x, z: pl.z,
        owner: lease ? lease.ownerLower : null,
        ownerName: lease ? lease.ownerName : null,
        uid: lease ? (lease.uid ?? null) : null,
        name: lease ? (lease.name ?? null) : null, // 地块名（反馈包）
        rentedAt: lease ? lease.rentedAt : null,
        expiresAt: lease ? lease.expiresAt : null,
        buildings: lease ? lease.buildings.length : 0 };
    });
  }
  function gmListingsList() {
    expireListings();
    return [...world.listings.values()].filter(l => l.status === 'active')
      .sort((x, y) => y.createdAt - x.createdAt).map(publicListing);
  }
  function gmStateMsg() {
    return { type: 'gm_state', overview: gmOverview(),
      online: gmOnlineList(),
      reports: world.reports.slice(-100),
      plots: (expirePlots(), PLOTS.map(publicPlot)), env: envSnapshot() };
  }
  function auditGM(player, action, target, detail) {
    world.gmAudit.push({ ts: Date.now(), gm: player.username, action,
      target: target ?? null, detail: detail ?? null });
    if (world.gmAudit.length > 500)
      world.gmAudit.splice(0, world.gmAudit.length - 500);
    saveDataNow(); // 审计立即落盘
  }
  async function handleGM(conn, msg) { // async：gm_reset_password 需 scrypt
    const player = gmActor(conn); // 游戏内 player 或 admin 页 pendingAccount
    if (!player || !isGMUsername(player.usernameLower))
      return conn.send({ type: 'gm_rejected', action: msg.type, reason: 'not_gm' });
    const result = (action, ok, detail, extra = {}) =>
      conn.send({ type: 'gm_result', action, ok, detail, ...extra });
    if (msg.type === 'gm_panel' || msg.type === 'gm_reports')
      return conn.send(gmStateMsg());
    if (msg.type === 'gm_overview')
      return conn.send({ type: 'gm_overview', overview: gmOverview(),
        online: gmOnlineList(), plots: gmPlotsList(),
        reports: world.reports.slice(-100), env: envSnapshot() });
    if (msg.type === 'gm_accounts')
      return conn.send({ type: 'gm_accounts', accounts: gmAccountsList(),
        serverTime: Date.now() });
    if (msg.type === 'gm_listings')
      return conn.send({ type: 'gm_listings', listings: gmListingsList(),
        serverTime: Date.now() });
    if (msg.type === 'gm_audit') {
      const limit = Math.min(Math.max(msg.limit | 0 || 100, 1), 500);
      return conn.send({ type: 'gm_audit',
        audit: world.gmAudit.slice(-limit), total: world.gmAudit.length,
        serverTime: Date.now() });
    }
    if (msg.type === 'gm_market_delist') {
      expireListings();
      const l = world.listings.get(String(msg.listingId || ''));
      if (!l || l.status !== 'active')
        return result('market_delist', false, 'listing_gone');
      world.listings.delete(l.id);
      const view = refundListing(l); // 挂卖退物资/求购退豆币（离线也退）
      if (!view) return result('market_delist', false, 'no_such_user');
      logEconomy({ kind: 'market_gm_delist', seller: l.seller,
        item: l.item, qty: l.qty, by: player.usernameLower });
      auditGM(player, 'market_delist', l.seller,
        `listing=${l.id} ${l.item}x${l.qty} price=${l.price}`);
      if (view.online) {
        pushInventory(view.online);
        view.online.conn.send({ type: 'market_notice', action: 'gm_delist',
          listing: publicListing(l) });
      } else saveDataNow();
      return result('market_delist', true,
        `delisted ${l.id} ${l.item}x${l.qty} -> ${l.seller}`,
        { listingId: l.id, seller: l.seller });
    }
    if (msg.type === 'gm_report_handle') {
      const r = world.reports.find(x =>
        (msg.reportId && x.id === String(msg.reportId)) ||
        (!msg.reportId && x.ts === msg.ts && x.from === msg.from &&
         x.to === String(msg.to || '').toLowerCase()));
      if (!r) return result('report_handle', false, 'no_such_report');
      r.handled = true; r.handledBy = player.username;
      r.handledAt = Date.now();
      auditGM(player, 'report_handle', r.to, `from=${r.from}`);
      saveDataNow();
      return result('report_handle', true, `report handled -> ${r.to}`,
        { reportId: r.id || null });
    }
    if (msg.type === 'gm_message') {
      const target = msg.playerId ? world.players.get(String(msg.playerId))
        : msg.username
          ? onlineByUsername.get(String(msg.username).toLowerCase()) : null;
      if (!target) return result('message', false, 'not_online');
      const text = filterChat(String(msg.text || '')
        .replace(/\s+/g, ' ').trim().slice(0, 200));
      if (!text) return result('message', false, 'empty');
      auditGM(player, 'message', target.username || target.name, text);
      target.conn.send({ type: 'chat_msg', channel: 'friend', gm: true,
        text: '[GM] ' + text, ts: Date.now(),
        from: { id: null, uid: player.uid, name: 'GM ' + player.name,
          username: player.username },
        to: target.username || null });
      return result('message', true, `sent to ${target.username || target.name}`,
        { username: target.username || null, playerId: target.id });
    }
    if (msg.type === 'gm_kick') {
      const target = msg.playerId ? world.players.get(String(msg.playerId))
        : msg.username ? onlineByUsername.get(String(msg.username).toLowerCase()) : null;
      if (!target) return result('kick', false, 'not_online');
      if (target.usernameLower && target.usernameLower === player.usernameLower)
        return result('kick', false, 'cannot_kick_self');
      const label = target.username || target.name;
      auditGM(player, 'kick', label, `playerId=${target.id} uid=${target.uid ?? 'guest'}`);
      result('kick', true, `kicked ${label}`,
        { username: target.username || null, playerId: target.id, uid: target.uid ?? null });
      target.conn.send({ type: 'kicked', reason: 'gm' });
      target.conn.close(4004);
      log(`[maodou] GM ${player.username} 踢出 ${label}`);
      return;
    }
    if (msg.type === 'gm_ban' || msg.type === 'gm_unban') {
      const toUn = String(msg.username || '').toLowerCase();
      const target = world.accounts.get(toUn);
      if (!target) return result(msg.type === 'gm_ban' ? 'ban' : 'unban', false, 'no_such_user');
      if (msg.type === 'gm_ban' && toUn === player.usernameLower)
        return result('ban', false, 'cannot_ban_self');
      if (msg.type === 'gm_ban') {
        const minutes = Math.min(Math.max(Number(msg.minutes) || 60, 1), 60 * 24 * 30);
        target.bannedUntil = Date.now() + minutes * 60000;
        auditGM(player, 'ban', target.username, `minutes=${minutes}`);
        result('ban', true, `banned ${target.username} ${minutes} minutes`,
          { username: target.username, uid: target.uid ?? null, bannedUntil: target.bannedUntil });
        const on = onlineByUsername.get(toUn);
        if (on) { on.conn.send({ type: 'banned', bannedUntil: target.bannedUntil }); on.conn.close(4003); }
        log(`[maodou] GM ${player.username} 封禁账号 ${toUn} ${minutes} 分钟`);
      } else {
        target.bannedUntil = 0;
        auditGM(player, 'unban', target.username, 'unbanned');
        result('unban', true, `unbanned ${target.username}`,
          { username: target.username, uid: target.uid ?? null });
      }
      return;
    }
    if (msg.type === 'gm_grant') {
      const toUn = String(msg.username || '').toLowerCase();
      const target = world.accounts.get(toUn);
      if (!target) return result('grant', false, 'no_such_user');
      const hasCoins = msg.coins !== undefined && msg.coins !== null;
      const hasItem = msg.item !== undefined && msg.item !== null && msg.item !== '';
      if (!hasCoins && !hasItem) return result('grant', false, 'nothing_to_grant');
      if (hasCoins && (!Number.isInteger(msg.coins) || Math.abs(msg.coins) > COIN_MAX))
        return result('grant', false, 'bad_coins');
      const item = hasItem ? String(msg.item) : null;
      const isTool = hasItem && TOOL_IDS.includes(item); // GM 也可直接发工具（耐久 100）
      if (hasItem && !TRADE_ITEM_IDS.includes(item) && !isTool)
        return result('grant', false, 'unknown_item');
      const qty = msg.qty === undefined ? 1 : msg.qty;
      if (hasItem && !validQty(qty)) return result('grant', false, 'bad_qty');
      const view = accountInvView(toUn); // 在线改 player，离线改账号背包
      if (!view.inv.fish) view.inv.fish = {};
      if (!view.inv.ores) view.inv.ores = {};
      if (!view.inv.gear) view.inv.gear = sanitizeGear(null);
      for (const f of FISH_SPECIES) if (!Number.isInteger(view.inv.fish[f.id])) view.inv.fish[f.id] = 0;
      for (const k of Object.keys(ORE_HP)) if (!Number.isInteger(view.inv.ores[k])) view.inv.ores[k] = 0;
      const parts = [];
      let grantedQty = 0;
      if (hasCoins) {
        const cur = roundCoins(view.coinsObj.coins);
        view.coinsObj.coins = roundCoins(clamp(cur + msg.coins, 0, COIN_MAX)); // 余额不为负
        parts.push(`coins ${msg.coins >= 0 ? '+' : ''}${msg.coins} -> ${view.coinsObj.coins}`);
      }
      if (hasItem && isTool) {
        grantedQty = 1;
        if (view.online) view.online.tools[item] = TOOL_DURABILITY;
        else {
          target.inventory.tools = sanitizeTools(target.inventory.tools);
          target.inventory.tools[item] = TOOL_DURABILITY;
        }
        parts.push(`${item} durability=${TOOL_DURABILITY}`);
      } else if (hasItem) {
        grantedQty = Math.max(0, Math.min(qty, ITEM_MAX - itemCount(view.inv, item)));
        addItemTo(view.inv, item, grantedQty);
        parts.push(`${item} +${grantedQty}`);
      }
      if (view.online) {
        pushInventory(view.online);
        if (isTool) broadcast({ type: 'player_tools', id: view.online.id,
          tools: toolsSummary(view.online) });
      }
      const detail = parts.join(', ');
      auditGM(player, 'grant', target.username, detail);
      return result('grant', true, detail,
        { username: target.username, uid: target.uid ?? null,
          coins: roundCoins(view.coinsObj.coins), item, qty: grantedQty });
    }
    if (msg.type === 'gm_clear_plot') {
      expirePlots();
      const plot = PLOT_BY_ID.get(String(msg.plotId || ''));
      if (!plot) return result('clear_plot', false, 'unknown_plot');
      const lease = world.plots.get(plot.id);
      if (!lease) return result('clear_plot', false, 'plot_free');
      const n = lease.buildings.length;
      lease.buildings = []; // 只清建筑，租约保留
      auditGM(player, 'clear_plot', plot.id,
        `owner=${lease.ownerLower} buildings=${n}`);
      broadcast({ type:'plot_update', action:'gm_clear', plot:publicPlot(plot) });
      saveDataNow();
      return result('clear_plot', true, `cleared ${n} buildings on ${plot.id}`,
        { plotId:plot.id, cleared:n });
    }
    if (msg.type === 'gm_reset_quests') {
      const toUn = String(msg.username || '').toLowerCase();
      const target = world.accounts.get(toUn);
      if (!target) return result('reset_quests', false, 'no_such_user');
      target.quests = freshQuestState(); // 清空并自动接主线第一环
      auditGM(player, 'reset_quests', target.username, 'quests reset');
      const on = onlineByUsername.get(toUn);
      if (on) pushQuestState(on);
      return result('reset_quests', true, `quests reset for ${target.username}`,
        { username: target.username, uid: target.uid ?? null });
    }
    if (msg.type === 'gm_reset_wishes') {
      const toUn = String(msg.username || '').toLowerCase();
      const target = world.accounts.get(toUn);
      if (!target) return result('reset_wishes', false, 'no_such_user');
      target.wishes = freshWishState(); // 清心愿进度与称号（方便测试）
      auditGM(player, 'reset_wishes', target.username, 'wishes reset');
      const on = onlineByUsername.get(toUn);
      if (on) { refreshPlayerTitles(on); pushWishState(on);
        broadcast({ type:'player_title', id:on.id, title:on.title,
          titles:[...on.titles] }, on.id); }
      saveDataNow();
      return result('reset_wishes', true, `wishes reset for ${target.username}`,
        { username: target.username, uid: target.uid ?? null });
    }
    if (msg.type === 'gm_reset_fishdex') {
      const toUn = String(msg.username || '').toLowerCase();
      const target = world.accounts.get(toUn);
      if (!target) return result('reset_fishdex', false, 'no_such_user');
      target.fishDex = freshFishDex(); // 清图鉴与渔王称号
      auditGM(player, 'reset_fishdex', target.username, 'fishdex reset');
      const on = onlineByUsername.get(toUn);
      if (on) { refreshPlayerTitles(on); on.conn.send(fishDexMsg(on));
        broadcast({ type:'player_title', id:on.id, title:on.title,
          titles:[...on.titles] }, on.id); }
      saveDataNow();
      return result('reset_fishdex', true, `fishdex reset for ${target.username}`,
        { username: target.username, uid: target.uid ?? null });
    }
    if (msg.type === 'gm_set_weather') {
      const weather = String(msg.weather || '');
      if (!WEATHER_TYPES.includes(weather))
        return result('set_weather', false, 'unknown_weather');
      auditGM(player, 'set_weather', null, weather);
      setWeather(weather, 'gm');
      return result('set_weather', true, `weather=${weather}`, { env: envSnapshot() });
    }
    if (msg.type === 'gm_set_time') {
      let minutes = Number(msg.minutes);
      if (!isFinite(minutes) && isFinite(Number(msg.hour)))
        minutes = Number(msg.hour) * 60;
      if (!isFinite(minutes)) return result('set_time', false, 'bad_time');
      minutes = ((minutes % 1440) + 1440) % 1440;
      const now = Date.now();
      world.env.dayOffsetMs = minutes / 1440 * dayMs - (now % dayMs);
      auditGM(player, 'set_time', null, `minutes=${Math.round(minutes)}`);
      broadcast({ type: 'env', ...envSnapshot(), by: 'gm' });
      const hh = Math.floor(minutes / 60), mm = Math.floor(minutes % 60);
      log(`[maodou] GM ${player.username} 设置游戏时间 ${hh}:${String(mm).padStart(2, '0')}`);
      return result('set_time', true,
        `time=${hh}:${String(mm).padStart(2, '0')}`, { env: envSnapshot() });
    }
    if (msg.type === 'gm_set_season') {
      const season = String(msg.season || '');
      if (season !== 'auto' && !SEASONS.includes(season))
        return result('set_season', false, 'unknown_season');
      if (season === 'auto') delete world.env.seasonOverride;
      else world.env.seasonOverride = season; // 临时覆盖，重启失效
      auditGM(player, 'set_season', null, season);
      checkSeasonFestivalChange('gm');
      broadcast({ type: 'env', ...envSnapshot(), by: 'gm' });
      return result('set_season', true,
        `season=${currentSeasonFestival().season}`, { env: envSnapshot() });
    }
    if (msg.type === 'gm_set_festival') {
      const festival = String(msg.festival || '');
      if (festival !== 'auto' && festival !== 'none' &&
          !FESTIVALS.includes(festival))
        return result('set_festival', false, 'unknown_festival');
      if (festival === 'auto') delete world.env.festivalOverride;
      else world.env.festivalOverride = festival; // 'none'=临时无节日
      auditGM(player, 'set_festival', null, festival);
      checkSeasonFestivalChange('gm');
      broadcast({ type: 'env', ...envSnapshot(), by: 'gm' });
      return result('set_festival', true,
        `festival=${currentSeasonFestival().festival || 'none'}`,
        { env: envSnapshot() });
    }
    if (msg.type === 'gm_announce') {
      const text = filterChat(String(msg.text || '').replace(/\s+/g, ' ').trim().slice(0, 200));
      if (!text) return result('announce', false, 'empty');
      auditGM(player, 'announce', null, text);
      broadcast({ type: 'announcement', text, from: player.username,
        fromName: player.name, uid: player.uid ?? null, ts: Date.now() }); // 全房间含访客
      return result('announce', true, text);
    }
    if (msg.type === 'gm_set_uid') {
      const toUn = String(msg.username || '').toLowerCase();
      const target = world.accounts.get(toUn);
      if (!target) return result('set_uid', false, 'no_such_user');
      const newUid = msg.newUid;
      if (!Number.isInteger(newUid) || newUid < 1 || newUid > 999999)
        return result('set_uid', false, 'bad_uid');
      for (const other of world.accounts.values())
        if (other !== target && other.uid === newUid)
          return result('set_uid', false, 'uid_taken');
      const oldUid = target.uid ?? null;
      target.uid = newUid;
      world.nextUid = Math.max(world.nextUid, newUid + 1);
      const on = onlineByUsername.get(toUn);
      if (on) on.uid = newUid;
      for (const lease of world.plots.values())
        if (lease.ownerLower === toUn) lease.uid = newUid;
      // 好友/队伍引用的是 username，不受 uid 变更影响；仅刷新展示用 uid
      for (const un of target.friends || []) pushFriendState(un);
      if (target.teamId) pushTeamState(world.teams.get(target.teamId));
      auditGM(player, 'set_uid', target.username, `uid ${oldUid} -> ${newUid}`);
      if (on) broadcast({ type: 'player_uid', id: on.id, uid: newUid,
        username: target.username });
      saveDataNow();
      log(`[maodou] GM ${player.username} 修改 ${target.username} uid ${oldUid} -> ${newUid}`);
      return result('set_uid', true, `uid ${oldUid} -> ${newUid}`,
        { username: target.username, uid: newUid, oldUid });
    }
    if (msg.type === 'gm_reset_password') {
      const toUn = String(msg.username || '').toLowerCase();
      const target = world.accounts.get(toUn);
      if (!target) return result('reset_password', false, 'no_such_user');
      const newPassword = String(msg.newPassword || '');
      if (newPassword.length < 6 || newPassword.length > 64)
        return result('reset_password', false, 'bad_password_format');
      const { salt, hash } = await scryptHash(newPassword);
      target.salt = salt; target.hash = hash;
      target.sessions = []; // 全部 token 失效
      invalidatePending(target, conn);
      auditGM(player, 'reset_password', target.username,
        'password reset; all sessions invalidated'); // 审计不记密码
      result('reset_password', true, `password reset for ${target.username}`,
        { username: target.username, uid: target.uid ?? null });
      const on = onlineByUsername.get(toUn);
      if (on) { on.conn.send({ type: 'kicked', reason: 'password_reset' });
        on.conn.close(4004); }
      saveDataNow();
      log(`[maodou] GM ${player.username} 重置 ${target.username} 密码`);
      return;
    }
    return conn.send({ type: 'gm_rejected', action: msg.type, reason: 'unknown_action' });
  }

  function onMessage(conn, msg) {
    if (msg.type === 'hello') return handleHello(conn, msg);
    if (msg.type === 'auth_register' || msg.type === 'auth_login' || msg.type === 'auth_token')
      return void handleAuth(conn, msg);
    if (msg.type.startsWith('admin_')) return handleAdmin(conn, msg);
    if (msg.type.startsWith('gm_')) return void handleGM(conn, msg);
    const player = conn.player;
    if (!player) return; // 未 hello 的消息一律忽略
    switch (msg.type) {
      case 'move': handleMove(player, msg); break;
      case 'chop': handleChop(player, msg); break;
      case 'fish_cast': handleFishCast(player, msg); break;
      case 'fish_hook': handleFishHook(player, false); break;
      case 'fish_retrieve': handleFishRetrieve(player); break;
      case 'fish_net_throw': handleFishNetThrow(player); break;
      case 'fish_reel': handleFishHook(player, true); break; // 旧客户端兼容
      case 'fish_pull': handleFishPull(player, msg); break;
      case 'fish_dex_list': player.conn.send(fishDexMsg(player)); break;
      case 'fish_cancel': player.fishing = null; break;
      case 'mine': handleMine(player, msg); break;
      case 'craft': handleCraft(player, msg); break;
      case 'cook': handleCook(player, msg); break;
      case 'eat': handleEat(player, msg); break;
      case 'cook_state': player.conn.send(cookStateMsg(player)); break;
      case 'festival_claim': handleFestivalClaim(player); break;
      case 'plot_rent': case 'plot_renew': case 'plot_release':
      case 'plot_rename': case 'plot_place_house': case 'plot_dismantle_house':
      case 'build_place': case 'build_remove': handleLand(player, msg); break;
      case 'account_bind': case 'account_change_password':
        void handleAccount(player, msg); break;
      case 'bike_mount': handleBikeMount(player, msg); break;
      case 'bus_board': handleBusBoard(player, msg); break;
      case 'bus_alight': handleBusAlight(player); break;
      case 'bike_dismount': handleBikeDismount(player, msg); break;
      case 'chat': handleChat(player, msg); break;
      case 'rename': handleRename(player, msg); break;
      case 'friend_search': case 'friend_request': case 'friend_respond':
      case 'friend_list': case 'friend_remove': handleFriend(player, msg); break;
      case 'team_create': case 'team_invite': case 'team_respond':
      case 'team_leave': case 'team_disband': handleTeam(player, msg); break;
      case 'report': handleReport(player, msg); break;
      case 'shop_sell': handleShopSell(player, msg); break;
      case 'shop_buy': handleShopBuy(player, msg); break;
      case 'farm_action': handleFarm(player, msg); break;
      case 'ranch_action': handleRanch(player, msg); break;
      case 'trade_request': case 'trade_respond': case 'trade_offer':
      case 'trade_confirm': case 'trade_cancel': handleTrade(player, msg); break;
      case 'market_list': case 'market_create': case 'market_buy':
      case 'market_cancel': case 'market_sell_to': handleMarket(player, msg); break;
      case 'quest_list': case 'quest_accept': case 'quest_turnin':
      case 'quest_abandon': handleQuest(player, msg); break;
      case 'wish_list': case 'wish_accept': case 'wish_advance':
        handleWish(player, msg); break;
      case 'ping': conn.send({ type: 'pong', t: msg.t }); break;
    }
  }

  function onClose(conn) {
    conns.delete(conn);
    const player = conn.player;
    if (!player) return;
    if (player.bikeId) {
      const b = bikesFor(player).get(player.bikeId);
      if (b && b.riderId === player.id) {
        b.x = player.x; b.z = player.z; b.heading = player.heading; b.riderId = null; b.idleSince = Date.now();
        broadcastAoi({ type: 'bike', ...publicBike(b), chunk: chunkCodeAt(b.x, b.z) }, b.x, b.z, player.id);
      }
    }
    const wasBusId = player.busId; player.busId = null;
    if (player.tradeId) { const tr = world.trades.get(player.tradeId);
      if (tr) closeTrade(tr, 'offline'); }
    if (player.usernameLower) { const req = world.tradeRequests.get(player.usernameLower);
      if (req) { world.tradeRequests.delete(player.usernameLower);
        const tr = world.trades.get(req.tradeId); if (tr) closeTrade(tr, 'offline'); } }
    persistPlayer(player); // 账号背包/位置落盘
    if (player.usernameLower) saveDataNow(); // 断线立即刷盘，不等防抖
    if (player.usernameLower) {
      onlineByUsername.delete(player.usernameLower);
      const a = accountOf(player);
      if (a) for (const un of a.friends || []) pushFriendState(un);
      if (player.teamId) pushTeamState(world.teams.get(player.teamId));
    }
    unindexPlayer(player);
    world.players.delete(player.id);
    dirtyMoves.delete(player.id);
    if (wasBusId) broadcast(busSnapshot(player.group), null, player.group);
    broadcast({ type: 'player_leave', id: player.id,
      online: world.players.size }, null, player.group);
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
        reindexPlayer(p);
        dirtyMoves.set(p.id, { type: 'player_move', id: p.id, uid: p.uid ?? null,
          x: p.x, z: p.z, tools: toolsSummary(p),
          heading: p.heading, bikeId: null, busId: bus.id, group: p.group,
          chunk: chunkCodeAt(p.x, p.z) });
      }
    }
    if (tickCount % 5 === 0 && world.players.size) broadcast(busSnapshot());
    if (tickCount % 50 === 0)
      for (const p of world.players.values()) if (p.usernameLower) persistPlayer(p);
    if (tickCount % 300 === 0) expireListings(); // 每 30 秒巡检交易行过期挂单
    if (tickCount % 100 === 0) expirePlots();    // 每 10 秒巡检地块到期
    if (tickCount % 100 === 0) {
      // 单车闲置回站：下车/断线后 60 秒无人骑且不在原车位，自动回站（防出生点无车）
      for (const b of world.bikesByGroup.guest.values()) {
        if (b.riderId || !b.idleSince || now0 - b.idleSince < 60000) continue;
        if (Math.hypot(b.x - b.homeX, b.z - b.homeZ) < 3) { b.idleSince = null; continue; }
        b.x = b.homeX; b.z = b.homeZ; b.heading = b.homeHeading; b.idleSince = null;
        broadcast({ type: 'bike', ...publicBike(b), chunk: chunkCodeAt(b.x, b.z), returned: true });
      }
    }
    if (tickCount % 10 === 0 && now0 >= world.env.weatherUntil)
      setWeather(nextWeather(world.env.weather)); // 七期天气状态机
    if (tickCount % 100 === 0) checkSeasonFestivalChange(); // 季节/节日跨日广播 env
    if (dirtyMoves.size) {
      // AOI：移动只广播给 300m 内（同+邻接 chunk）玩家，远处靠 presence
      for (const m of dirtyMoves.values()) broadcastAoi(m, m.x, m.z, m.id);
      dirtyMoves = new Map();
    }
    if (tickCount % 50 === 0 && world.players.size)
      // presence 低频全服位置（5s）：小地图/在线人数不受 AOI 影响
      broadcast({ type: 'presence', online: world.players.size,
        players: [...world.players.values()].map(p => ({ id: p.id,
          x: Math.round(p.x * 10) / 10, z: Math.round(p.z * 10) / 10,
          chunk: chunkCodeAt(p.x, p.z) })) });
    const now = Date.now();
    {
      const groupResources = world.resourcesByGroup.guest.map;
      if (groupResources) for (const r of groupResources.values()) {
        if (r.respawn_at && now >= r.respawn_at) {
          r.remaining = r.maxRemaining; r.respawn_at = null;
          broadcastAoi({ ...publicResource(r), type: 'resource', felled: false, respawned: true,
            chunk: chunkCodeAt(r.x, r.z) }, r.x, r.z);
        }
      }
    }
    // 钓鱼：咬钩通知/窗口过期/挣扎模拟（服务端权威）
    for (const p of world.players.values()) tickFishing(p, now);
    // 烹饪到时入包 + buff 过期广播
    for (const p of world.players.values()) {
      finishCooking(p, now);
      if (p.buff && p.buff.until <= now) {
        p.buff = null;
        broadcast({ type: 'player_buff', id: p.id, buff: null });
        persistPlayer(p);
      }
    }
  }, MOVE_TICK_MS);
  const farmTimer = setInterval(() => { // 种田生长结算（离线玩家照常推进）
    const now = Date.now();
    const dt = world.lastFarmTick > 0 ? now - world.lastFarmTick : farmTickMs;
    world.lastFarmTick = now;
    if (farmAdvance(dt, now)) broadcastFarm();
    if (ranchAdvance(dt, now)) broadcastRanch(); // 养殖共用同一种田 tick
    saveData(); // 持久化 progress + lastFarmTick（防抖写盘）
  }, Math.max(50, farmTickMs));
  if (farmTimer.unref) farmTimer.unref();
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
      clearInterval(tick); clearInterval(heartbeat); clearInterval(farmTimer);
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
