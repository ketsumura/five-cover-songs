// Vercel Serverless Function: みんなの選曲集計
// GET /api/stats?keys=solo:名前,unit:名前,... → 各組の上位3曲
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

async function handleGet(req, res) {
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
res.status(200).json({ enabled: false, stats: {}});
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
