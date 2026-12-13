// Vercel Serverless Function: みんなの選曲集計
// GET /api/stats?keys=solo:名前,unit:名前,... → 各組の上位3曲
// GET /api/stats?ranking=1 → 全体ランキング（組×曲 上位20件＋よく選ばれている組 上位10件）
// GET /api/stats?cleanup=<token> → 【一時措置】テスト記録「テスト曲／アーティスト名」の削除（実行後はこのエンドポイントごと外す）
// POST /api/stats { picks: [{key,name,title,artist,trackId}]} → 記録
//
// DBは Upstash Redis（Vercel Marketplace連携）。連携すると環境変数
// KV_REST_API_URL / KV_REST_API_TOKEN が自動で入る（UPSTASH_REDIS_REST_* も可）。
// 環境変数が未設定の間は { enabled: false} を返し、集計機能だけ静かに無効化される。
// npm依存なし（Redis REST APIをfetchで叩く）なので、ファイル追加だけで動く。
//
// 保存するもの: 組キーごとの曲の得票数と表示用タイトル/アーティストのみ。
// IPアドレスは生では保存せず、レート制限・連投抑制用にハッシュ化して短時間だけ使う。

const crypto = require("crypto");

const REDIS_URL = process.env.KV_REST_API_URL || process.env.UPSTASH_REDIS_REST_URL || "";
const REDIS_TOKEN = process.env.KV_REST_API_TOKEN || process.env.UPSTASH_REDIS_REST_TOKEN || "";
const ENABLED = Boolean(REDIS_URL && REDIS_TOKEN);

const MAX_PICKS = 5;
const RATE_LIMIT_PER_MIN = 10; // 同一IPからの記録は1分に10回まで
const DEDUPE_TTL_SEC = 10 * 60; // 同一内容の連投は10分間弾く
const RANKING_PICKS_LIMIT = 20; // 組×曲ランキングの表示件数
const RANKING_GROUPS_LIMIT = 10; // よく選ばれている組ランキングの表示件数
const RANKING_MAX_KEYS = 400; // SCANで拾う組キーの上限（暴走防止）
const RANKING_MAX_SONGS_PER_ENTRY = 200; // 1組あたり集計する曲数の上限
// 【一時措置】テスト記録クリーンアップ用ワンタイムトークン。削除実行後はこの定数と handleCleanup を外すこと。
const CLEANUP_TOKEN = "1f4741d935cb4098dcde950c17c4b06c0047630f3dacba41";
const CLEANUP_TITLE = "テスト曲";
const CLEANUP_ARTIST = "アーティスト名";

async function redisPipeline(commands) {
const res = await fetch(REDIS_URL.replace(/\/$/, "") + "/pipeline", {
method: "POST",
headers: {
Authorization: "Bearer " + REDIS_TOKEN,
"Content-Type": "application/json",
},
body: JSON.stringify(commands),
});
if (!res.ok) throw new Error("redis " + res.status);
const data = await res.json();
return data.map((d) => {
if (d && d.error) throw new Error("redis: " + d.error);
return d? d.result: null;
});
}

function clientIp(req) {
return (
String(req.headers["x-forwarded-for"] || "").split(",")[0].trim() ||
(req.socket && req.socket.remoteAddress) ||
"unknown"
);
}
function hash(s) {
return crypto.createHash("sha256").update(s).digest("hex").slice(0, 32);
}

// 表記ゆれ対策の正規化（NFKC・小文字化・空白と記号の除去）
function normalize(s) {
return String(s || "")
.normalize("NFKC")
.toLowerCase()
.replace(/[\s・･\-‐-―ー~〜!！?？.,、。'"’“”()（）[\]]/g, "");
}
function songKey(pick) {
const id = String(pick.trackId || "").replace(/\D/g, "");
if (id) return "id:" + id;
return "txt:" + normalize(pick.title) + "\u0000" + normalize(pick.artist);
}
function validEntryKey(key) {
return (
typeof key === "string" &&
/^(solo|unit):/.test(key) &&
key.length >= 6 &&
key.length <= 80 &&
!/[\u0000-\u001f\u007f]/.test(key)
);
}
function cleanText(s, max) {
return String(s || "").replace(/[\u0000-\u001f\u007f]/g, " ").trim().slice(0, max);
}

// ===== 全体ランキング =====
// stats:* をSCANして集計する。stats:total のような組キー以外は validEntryKey で除外。
function entryNameOf(key) {
const i = key.indexOf(":");
return i >= 0 ? key.slice(i + 1) : key;
}
function entryKindOf(key) {
return key.startsWith("unit:") ? "unit" : "solo";
}
// 同票の並びを安定させる比較（票数降順 → 名前昇順 → 曲名/曲キー昇順）
function compareRanked(a, b, labelOf) {
if (b.count !== a.count) return b.count - a.count;
if (a.name !== b.name) return a.name < b.name ? -1 : 1;
const la = labelOf(a);
const lb = labelOf(b);
return la < lb ? -1 : la > lb ? 1 : 0;
}
async function scanEntryKeys() {
const found = new Set();
let cursor = "0";
for (let iter = 0; iter < 50; iter++) {
const [result] = await redisPipeline([
["SCAN", cursor, "MATCH", "stats:*", "COUNT", 200],
]);
if (!Array.isArray(result)) break;
cursor = String(result[0] || "0");
for (const redisKey of result[1] || []) {
const key = String(redisKey).slice("stats:".length);
if (validEntryKey(key)) found.add(key);
if (found.size >= RANKING_MAX_KEYS) return Array.from(found);
}
if (cursor === "0") break;
}
return Array.from(found);
}
async function handleRanking(req, res) {
const keys = await scanEntryKeys();
const groups = [];
const candidates = [];
// 組ごとに上位曲（票数付き）をまとめて取得。コマンド数が多い場合は分割する
for (let i = 0; i < keys.length; i += 100) {
const chunk = keys.slice(i, i + 100);
const results = await redisPipeline(
chunk.map((k) => [
"ZREVRANGE", "stats:" + k, 0, RANKING_MAX_SONGS_PER_ENTRY - 1, "WITHSCORES",
])
);
chunk.forEach((key, j) => {
const flat = results[j] || [];
let total = 0;
for (let t = 0; t + 1 < flat.length; t += 2) {
const count = Number(flat[t + 1]) || 0;
if (count <= 0) continue;
total += count;
candidates.push({
key,
kind: entryKindOf(key),
name: entryNameOf(key),
songKey: String(flat[t]),
count,
});
}
if (total > 0) {
groups.push({ key, kind: entryKindOf(key), name: entryNameOf(key), total });
}
});
}
// メタ取得は上位候補だけに絞る（同票の並び替え用に少し多めに取る）
candidates.sort((a, b) => compareRanked(a, b, (x) => x.songKey));
const top = candidates.slice(0, RANKING_PICKS_LIMIT * 2);
const metaByKey = new Map();
for (const c of top) {
if (!metaByKey.has(c.key)) metaByKey.set(c.key, []);
metaByKey.get(c.key).push(c);
}
if (metaByKey.size) {
const metaKeys = Array.from(metaByKey.keys());
const metas = await redisPipeline(
metaKeys.map((k) => ["HMGET", "meta:" + k, ...metaByKey.get(k).map((c) => c.songKey)])
);
metaKeys.forEach((k, i) => {
const values = metas[i] || [];
metaByKey.get(k).forEach((c, j) => {
let meta = {};
try { meta = JSON.parse(values[j] || "{}"); } catch (e) { /* メタ欠落は空のまま */ }
c.title = typeof meta.title === "string" ? meta.title : "";
c.artist = typeof meta.artist === "string" ? meta.artist : "";
});
});
}
const picks = top
.sort((a, b) => compareRanked(a, b, (x) => x.title || ""))
.slice(0, RANKING_PICKS_LIMIT)
.map((c) => ({
key: c.key, kind: c.kind, name: c.name,
title: c.title || "", artist: c.artist || "", count: c.count,
}));
const topGroups = groups
.sort((a, b) => compareRanked(
{ count: a.total, name: a.name }, { count: b.total, name: b.name }, () => ""
))
.slice(0, RANKING_GROUPS_LIMIT);
res.setHeader("Cache-Control", "public, s-maxage=60, stale-while-revalidate=300");
res.status(200).json({ enabled: true, ranking: { picks, groups: topGroups } });
}

// ===== 【一時措置】テスト記録のクリーンアップ =====
// 曲名「テスト曲」かつアーティスト「アーティスト名」の記録だけを、
// 全組のsorted set（stats:<組キー>）とメタ（meta:<組キー>）から削除する。
// メタの表示名が完全一致するものだけが対象なので、他の記録には触れない。
// 実行後はこの関数と CLEANUP_TOKEN、handleGet 内の分岐を外すこと。
function cleanupTokenMatches(given) {
const a = crypto.createHash("sha256").update(String(given || "")).digest();
const b = crypto.createHash("sha256").update(CLEANUP_TOKEN).digest();
return crypto.timingSafeEqual(a, b);
}
async function handleCleanup(req, res) {
res.setHeader("Cache-Control", "no-store");
if (!cleanupTokenMatches(req.query && req.query.cleanup)) {
res.status(404).json({ error: "not found" });
return;
}
const keys = await scanEntryKeys();
// 各組のメタ（曲キー→表示名）をまとめて取得し、対象の曲キーを洗い出す
const targets = []; // { key, songKey }
for (let i = 0; i < keys.length; i += 100) {
const chunk = keys.slice(i, i + 100);
const results = await redisPipeline(chunk.map((k) => ["HGETALL", "meta:" + k]));
chunk.forEach((key, j) => {
const flat = results[j] || [];
for (let t = 0; t + 1 < flat.length; t += 2) {
let meta = {};
try { meta = JSON.parse(flat[t + 1] || "{}"); } catch (e) { continue; }
if (meta.title === CLEANUP_TITLE && meta.artist === CLEANUP_ARTIST) {
targets.push({ key, songKey: String(flat[t]) });
}
}
});
}
if (!targets.length) {
res.status(200).json({ enabled: true, cleanup: true, removed: 0, removedVotes: 0, entries: [] });
return;
}
// 削除前に票数を数える（stats:total の整合用）
const scores = await redisPipeline(
targets.map((t) => ["ZSCORE", "stats:" + t.key, t.songKey])
);
let removedVotes = 0;
targets.forEach((t, i) => { removedVotes += Number(scores[i]) || 0; });
// sorted setとメタから削除
const deleteCommands = [];
for (const t of targets) {
deleteCommands.push(["ZREM", "stats:" + t.key, t.songKey]);
deleteCommands.push(["HDEL", "meta:" + t.key, t.songKey]);
}
for (let i = 0; i < deleteCommands.length; i += 200) {
await redisPipeline(deleteCommands.slice(i, i + 200));
}
// 総票数カウンタも差し引く（存在し、正の値のときだけ。マイナスにはしない）
if (removedVotes > 0) {
const [totalRaw] = await redisPipeline([["GET", "stats:total"]]);
const total = Number(totalRaw) || 0;
if (total > 0) {
await redisPipeline([["INCRBY", "stats:total", -Math.min(total, removedVotes)]]);
}
}
const entries = Array.from(new Set(targets.map((t) => entryNameOf(t.key))));
res.status(200).json({
enabled: true, cleanup: true,
removed: targets.length, removedVotes, entries,
});
}

async function handleGet(req, res) {
if (req.query && req.query.cleanup !== undefined) {
await handleCleanup(req, res);
return;
}
if (req.query && String(req.query.ranking || "") === "1") {
await handleRanking(req, res);
return;
}
const keys = String((req.query && req.query.keys) || "")
.split(",")
.map((k) => k.trim())
.filter(validEntryKey)
.slice(0, MAX_PICKS);
if (!keys.length) {
res.status(200).json({ enabled: true, stats: {}});
return;
}
// 各組の上位3曲（sorted set）と表示用メタ（hash）をまとめて取得
const topResults = await redisPipeline(
keys.map((k) => ["ZREVRANGE", "stats:" + k, 0, 2, "WITHSCORES"])
);
const stats = {};
const metaCommands = [];
const metaIndex = [];
keys.forEach((k, i) => {
const flat = topResults[i] || [];
const songs = [];
for (let j = 0; j + 1 < flat.length; j += 2) {
songs.push({ songKey: flat[j], count: Number(flat[j + 1]) || 0});
}
stats[k] = songs;
if (songs.length) {
metaCommands.push(["HMGET", "meta:" + k,...songs.map((s) => s.songKey)]);
metaIndex.push(k);
}
});
if (metaCommands.length) {
const metas = await redisPipeline(metaCommands);
metaIndex.forEach((k, i) => {
const values = metas[i] || [];
stats[k].forEach((song, j) => {
let meta = {};
try { meta = JSON.parse(values[j] || "{}");} catch (e) { /* 表示名なし */}
song.title = meta.title || "";
song.artist = meta.artist || "";
delete song.songKey;
});
});
}
res.setHeader("Cache-Control", "public, s-maxage=60, stale-while-revalidate=300");
res.status(200).json({ enabled: true, stats});
}

async function handlePost(req, res) {
let body = req.body;
if (typeof body === "string") {
try { body = JSON.parse(body);} catch (e) { body = null;}
}
const rawPicks = body && Array.isArray(body.picks)? body.picks: null;
if (!rawPicks ||!rawPicks.length || rawPicks.length > MAX_PICKS) {
res.status(400).json({ error: "picks is required (1-5)"});
return;
}
const picks = [];
const seenKeys = new Set();
for (const p of rawPicks) {
const key = p && p.key;
const title = cleanText(p && p.title, 120);
const artist = cleanText(p && p.artist, 120);
if (!validEntryKey(key) ||!title || seenKeys.has(key)) {
res.status(400).json({ error: "invalid pick"});
return;
}
seenKeys.add(key);
picks.push({ key, title, artist, trackId: p.trackId});
}

const ipHash = hash("ip:" + clientIp(req));
const minute = Math.floor(Date.now() / 60000);
const payloadHash = hash(
ipHash + ":" + picks.map((p) => p.key + "=" + songKey(p)).sort().join("|")
);

// レート制限＋連投抑制を先に確認
const [rateCount, dedupeSet] = await redisPipeline([
["INCR", `rl:${ipHash}:${minute}`],
["SET", `dedupe:${payloadHash}`, "1", "EX", DEDUPE_TTL_SEC, "NX"],
]);
await redisPipeline([["EXPIRE", `rl:${ipHash}:${minute}`, 120]]);
if (Number(rateCount) > RATE_LIMIT_PER_MIN) {
res.status(429).json({ error: "too many requests"});
return;
}
if (!dedupeSet) {
res.status(200).json({ enabled: true, recorded: false, duplicate: true});
return;
}

const commands = [];
for (const p of picks) {
const sk = songKey(p);
commands.push(["ZINCRBY", "stats:" + p.key, 1, sk]);
commands.push([
"HSETNX", "meta:" + p.key, sk,
JSON.stringify({ title: p.title, artist: p.artist}),
]);
}
commands.push(["INCRBY", "stats:total", picks.length]);
await redisPipeline(commands);
res.status(200).json({ enabled: true, recorded: true, count: picks.length});
}

module.exports = async function handler(req, res) {
if (!ENABLED) {
// DB未連携の間は静かに無効化（既存機能を壊さない）
res.status(200).json({ enabled: false, stats: {}, ranking: { picks: [], groups: [] } });
return;
}
try {
if (req.method === "GET") await handleGet(req, res);
else if (req.method === "POST") await handlePost(req, res);
else res.status(405).json({ error: "method not allowed"});
} catch (e) {
res.status(502).json({ error: "stats unavailable"});
}
};

// ローカルテスト用
module.exports._test = { normalize, songKey, validEntryKey};
