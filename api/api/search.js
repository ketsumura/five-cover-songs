// Vercel Serverless Function: GET /api/search?q=曲名
// ブラウザは自サイトとだけ通信し、iTunes Search API への問い合わせは
// このサーバー側関数が行う（元サイトと同じ経路）。
//
// Apple の条件配慮:
// - 検索APIの目安（約20回/分）を守るため、同一検索語はサーバー側でキャッシュする
// - ジャケット等の販促素材はストア販促目的のため、候補には Apple Music への
//   リンク（trackViewUrl）を必ず添えて返す

const CACHE_TTL_MS = 60 * 60 * 1000; // 1時間
const CACHE_MAX = 500;
const cache = new Map(); // q -> { at, payload }

// 簡易レート制限（同一IPから1分間に30回まで）。インスタンス単位の目安。
const RATE_WINDOW_MS = 60 * 1000;
const RATE_MAX = 30;
const hits = new Map(); // ip -> [timestamps]

function rateLimited(ip) {
  const now = Date.now();
  const arr = (hits.get(ip) || []).filter((t) => now - t < RATE_WINDOW_MS);
  arr.push(now);
  hits.set(ip, arr);
  if (hits.size > 1000) hits.clear();
  return arr.length > RATE_MAX;
}

function cacheGet(q) {
  const hit = cache.get(q);
  if (!hit) return null;
  if (Date.now() - hit.at > CACHE_TTL_MS) {
    cache.delete(q);
    return null;
  }
  return hit.payload;
}

function cacheSet(q, payload) {
  if (cache.size >= CACHE_MAX) {
    // 古いものから捨てる
    const firstKey = cache.keys().next().value;
    cache.delete(firstKey);
  }
  cache.set(q, { at: Date.now(), payload });
}

module.exports = async function handler(req, res) {
  if (req.method !== "GET") {
    res.status(405).json({ error: "method not allowed" });
    return;
  }

  const q = String((req.query && req.query.q) || "").trim();
  if (!q || q.length > 100) {
    res.status(400).json({ error: "q is required (1-100 chars)" });
    return;
  }

  const ip =
    (req.headers["x-forwarded-for"] || "").split(",")[0].trim() ||
    req.socket?.remoteAddress ||
    "unknown";
  if (rateLimited(ip)) {
    res.status(429).json({ error: "too many requests" });
    return;
  }

  const cached = cacheGet(q);
  if (cached) {
    res.setHeader("Cache-Control", "public, s-maxage=3600, stale-while-revalidate=86400");
    res.status(200).json(cached);
    return;
  }

  const url =
    "https://itunes.apple.com/search?" +
    new URLSearchParams({
      term: q,
      country: "JP",
      media: "music",
      entity: "song",
      limit: "8",
      lang: "ja_jp",
    }).toString();

  let data;
  try {
    const upstream = await fetch(url, {
      headers: { "User-Agent": "FIVE-COVER-SONGS/1.0 (fan site song search)" },
    });
    if (!upstream.ok) throw new Error("upstream " + upstream.status);
    data = await upstream.json();
  } catch (e) {
    res.status(502).json({ error: "search upstream failed" });
    return;
  }

  const seen = new Set();
  const results = [];
  for (const item of data.results || []) {
    if (!item.trackName || !item.artistName) continue;
    const key = item.trackName + "\u0000" + item.artistName;
    if (seen.has(key)) continue;
    seen.add(key);
    results.push({
      title: item.trackName,
      artist: item.artistName,
      album: item.collectionName || "",
      artwork: item.artworkUrl100
        ? item.artworkUrl100.replace("100x100bb", "200x200bb")
        : "",
      appleMusicUrl: item.trackViewUrl || "",
    });
    if (results.length >= 8) break;
  }

  const payload = { results };
  cacheSet(q, payload);
  res.setHeader("Cache-Control", "public, s-maxage=3600, stale-while-revalidate=86400");
  res.status(200).json(payload);
};
