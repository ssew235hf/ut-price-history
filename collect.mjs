import fs from "node:fs";
import path from "node:path";
import zlib from "node:zlib";
import {fileURLToPath} from "node:url";

export const SHARD_COUNT = 64;
const ORIGIN = "https://r2.fut.gg";
const HOUR_RAW_CAP = 104;
const HOURLY_SLOTS_MAX = 168; // 7 days
const SLOT4H_MAX = 180; // 30 days
const BUCKET_SAMPLES_MAX = 6;
const DAY_MIN = 60000;
const HOUR_MS = 3600000;
const SLOT4H_MS = 4 * HOUR_MS;
const MONEY_MAX = 15000000;

export function shardOf(id) {
  const n = Number(id);
  return Number.isSafeInteger(n) && n > 0 ? n % SHARD_COUNT : 0;
}

function median(values) {
  const nums = (Array.isArray(values) ? values : [])
    .filter((v) => typeof v === "number" && Number.isFinite(v) && v > 0)
    .sort((a, b) => a - b);
  if (!nums.length) return null;
  const mid = nums.length >> 1;
  return nums.length % 2 === 1 ? Math.round(nums[mid]) : Math.round((nums[mid - 1] + nums[mid]) / 2);
}

export function decodeFutgg(indexData, priceData) {
  const idx = priceData && Number.isSafeInteger(priceData.id0) && Array.isArray(priceData.d) ? priceData : indexData;
  if (!idx || idx.v !== 2 || !Number.isSafeInteger(idx.id0) || !Array.isArray(idx.d)) {
    throw new Error("Invalid FUT.GG index format");
  }
  if (!priceData || priceData.v !== 2 || !Array.isArray(priceData.p) || !Array.isArray(priceData.s)) {
    throw new Error("Invalid FUT.GG price format");
  }
  if (priceData.p.length !== idx.d.length + 1 || priceData.s.length !== priceData.p.length) {
    throw new Error("Mismatched FUT.GG index and price lengths");
  }
  const out = [];
  let card = idx.id0;
  for (let n = 0; n < priceData.p.length; n += 1) {
    if (n > 0) card += idx.d[n - 1];
    const price = Number(priceData.p[n]);
    const category = Number(priceData.s[n]);
    if (Number.isSafeInteger(card) && card > 0 && Number.isFinite(price) && price > 0 && price <= MONEY_MAX && category === 0) {
      out.push({definitionId: card, price: Math.round(price), category});
    }
  }
  return out;
}

function appendBucket(buckets, epoch, price, minEpoch, maxBuckets) {
  const pruned = Array.isArray(buckets) ? buckets.filter(([ep]) => ep >= minEpoch) : [];
  let hit = pruned.find(([ep]) => ep === epoch);
  if (!hit) {
    hit = [epoch, [price]];
    pruned.push(hit);
    if (pruned.length > 1) pruned.sort((a, b) => a[0] - b[0]);
  } else if (hit[1].length < BUCKET_SAMPLES_MAX) {
    hit[1].push(price);
  }
  if (pruned.length > maxBuckets) return pruned.slice(-maxBuckets);
  return pruned;
}

export function ingestSnapshot(state, {game, platform, publishedAt, snapshot, prices}) {
  if (!state || typeof state !== "object") state = {version: 1, markets: {}};
  if (!state.markets || typeof state.markets !== "object") state.markets = {};
  const g = Number(game);
  const p = platform === "pc" ? "pc" : "ps5";
  const ts = Number.isFinite(Number(publishedAt)) && Number(publishedAt) > 0 ? Math.round(Number(publishedAt)) : Date.now();
  const key = `${g}:${p}`;
  const market = state.markets[key] ?? {publishedAt: 0, snapshot: "", updatedAt: 0, cards: {}};
  if (snapshot && market.snapshot === snapshot && market.publishedAt >= ts) {
    return market;
  }
  const tMin = Math.floor(ts / DAY_MIN);
  const hourEpoch = Math.floor(ts / HOUR_MS);
  const slot4hEpoch = Math.floor(ts / SLOT4H_MS);
  const cutoff26hMin = tMin - 26 * 60;
  const cutoff7dHour = hourEpoch - HOURLY_SLOTS_MAX;
  const cutoff30dSlot4h = slot4hEpoch - SLOT4H_MAX;

  for (const row of Array.isArray(prices) ? prices : []) {
    const defId = Number(row?.definitionId);
    const price = Number(row?.price);
    const cat = row?.category ?? 0;
    if (!Number.isSafeInteger(defId) || defId <= 0 || cat !== 0 || !Number.isFinite(price) || price <= 0 || price > MONEY_MAX) continue;
    const idKey = String(defId);
    const rec = market.cards[idKey] ?? {d: [], h: [], m: []};
    const dNext = (Array.isArray(rec.d) ? rec.d : []).filter(([t]) => t >= cutoff26hMin);
    if (dNext.length && dNext[dNext.length - 1][0] === tMin) {
      dNext[dNext.length - 1][1] = Math.round(price);
    } else if (!dNext.length || tMin > dNext[dNext.length - 1][0]) {
      dNext.push([tMin, Math.round(price)]);
    }
    rec.d = dNext.length > HOUR_RAW_CAP ? dNext.slice(-HOUR_RAW_CAP) : dNext;
    rec.h = appendBucket(rec.h, hourEpoch, Math.round(price), cutoff7dHour, HOURLY_SLOTS_MAX);
    rec.m = appendBucket(rec.m, slot4hEpoch, Math.round(price), cutoff30dSlot4h, SLOT4H_MAX);
    market.cards[idKey] = rec;
  }

  for (const [idKey, rec] of Object.entries(market.cards)) {
    rec.d = (rec.d ?? []).filter(([t]) => t >= cutoff26hMin);
    rec.h = (rec.h ?? []).filter(([ep]) => ep >= cutoff7dHour);
    rec.m = (rec.m ?? []).filter(([ep]) => ep >= cutoff30dSlot4h);
    if (rec.d.length === 0 && rec.h.length === 0 && rec.m.length === 0) {
      delete market.cards[idKey];
    }
  }

  market.publishedAt = Math.max(market.publishedAt || 0, ts);
  market.updatedAt = ts;
  if (snapshot) market.snapshot = snapshot;
  state.markets[key] = market;
  return market;
}

export function computeHourProfile(hourlyBuckets) {
  const buckets = Array.isArray(hourlyBuckets) ? hourlyBuckets : [];
  if (buckets.length < 16) return null;
  const days = new Set();
  const byHour = Array.from({length: 24}, () => []);
  const all = [];
  for (const [hEpoch, samples] of buckets) {
    const med = median(samples);
    if (med === null) continue;
    days.add(Math.floor(hEpoch / 24));
    const hr = ((hEpoch % 24) + 24) % 24;
    byHour[hr].push(med);
    all.push(med);
  }
  if (days.size < 2 || all.length < 16) return null;
  const overall = median(all);
  if (!overall || overall <= 0) return null;
  const pct = byHour.map((vals) => {
    if (!vals.length) return 0;
    const avg = vals.reduce((sum, v) => sum + v, 0) / vals.length;
    const rel = Math.round(((avg / overall) - 1) * 1000) / 10;
    return Object.is(rel, -0) ? 0 : rel;
  });
  return {pct, days: days.size};
}

export function computeDayMedians(hourlyBuckets) {
  const byDay = new Map();
  for (const [hEpoch, samples] of Array.isArray(hourlyBuckets) ? hourlyBuckets : []) {
    const med = median(samples);
    if (med === null) continue;
    const dayKey = new Date(hEpoch * HOUR_MS).toISOString().slice(0, 10);
    if (!byDay.has(dayKey)) byDay.set(dayKey, []);
    byDay.get(dayKey).push(med);
  }
  return [...byDay.entries()]
    .sort((a, b) => a[0].localeCompare(b[0]))
    .slice(-7)
    .map(([d, vals]) => [d, median(vals)])
    .filter(([, m]) => m !== null);
}

export function buildExport(state, game, platform) {
  const g = Number(game);
  const p = platform === "pc" ? "pc" : "ps5";
  const key = `${g}:${p}`;
  const market = state?.markets?.[key] ?? {publishedAt: null, updatedAt: null, cards: {}};
  const shards = Array.from({length: SHARD_COUNT}, (_, shard) => ({
    v: 1,
    game: g,
    platform: p,
    shard,
    publishedAt: market.publishedAt ?? null,
    cards: {}
  }));
  let cardCount = 0;
  for (const [idKey, rec] of Object.entries(market.cards ?? {})) {
    const defId = Number(idKey);
    if (!Number.isSafeInteger(defId) || defId <= 0) continue;
    const d = (rec.d ?? []).slice(-HOUR_RAW_CAP);
    const wBuckets = (rec.h ?? [])
      .map(([ep, samples]) => [ep * 60, median(samples)])
      .filter(([, val]) => val !== null);
    const w = wBuckets.length >= 2 ? wBuckets : d.slice();
    const mBuckets = (rec.m ?? [])
      .map(([ep, samples]) => [ep * 240, median(samples)])
      .filter(([, val]) => val !== null);
    const m = mBuckets.length >= 2 ? mBuckets : w.slice();
    if (!d.length && !w.length && !m.length) continue;
    const hp = computeHourProfile(rec.h);
    const dm = computeDayMedians(rec.h);
    shards[shardOf(defId)].cards[idKey] = {
      d,
      w,
      m,
      hr: hp ? hp.pct : null,
      hrDays: hp ? hp.days : 0,
      dm
    };
    cardCount += 1;
  }
  return {shards, cardCount, publishedAt: market.publishedAt ?? null, updatedAt: market.updatedAt ?? null};
}

async function fetchJson(url) {
  const res = await fetch(url, {headers: {Accept: "application/json"}});
  if (res.status === 404) return {notFound: true, status: 404, data: null};
  if (!res.ok) throw new Error(`HTTP ${res.status} for ${url}`);
  return {notFound: false, status: res.status, data: await res.json()};
}

async function collectFromNetwork(state, games, platforms) {
  for (const g of games) {
    const manifestRes = await fetchJson(`${ORIGIN}/${g}/manifest.json`);
    if (manifestRes.notFound || !manifestRes.data) {
      console.log(`[skip] season ${g} manifest not found (404)`);
      continue;
    }
    const manifest = manifestRes.data;
    const ver = manifest._version;
    if (!Number.isSafeInteger(ver) || ver < 1 || ver > 100) continue;
    const indexHash = typeof manifest["player-prices-index"] === "string" ? manifest["player-prices-index"] : null;
    let indexData = null;

    for (const plat of platforms) {
      const dynKey = `player-prices-${plat}-dyn`;
      const fullKey = `player-prices-${plat}`;
      const useDyn = typeof manifest[dynKey] === "string" && Boolean(indexHash);
      const targetKey = useDyn ? dynKey : fullKey;
      const targetHash = manifest[targetKey];
      if (typeof targetHash !== "string" || !targetHash) continue;

      if (useDyn && !indexData) {
        const idxUrl = `${ORIGIN}/${g}/player-prices-index.v${ver}.${indexHash}.json`;
        const idxRes = await fetchJson(idxUrl);
        indexData = idxRes.data;
      }
      const priceUrl = `${ORIGIN}/${g}/${targetKey}.v${ver}.${targetHash}.json`;
      const priceRes = await fetchJson(priceUrl);
      if (priceRes.notFound || !priceRes.data) continue;
      const prices = decodeFutgg(useDyn ? indexData : null, priceRes.data);
      const sec = manifest._published_at?.[targetKey];
      const publishedAt = Number.isFinite(Number(sec)) && Number(sec) > 0 ? Math.round(Number(sec) * 1000) : Date.now();
      const snap = useDyn ? `split:v${ver}:${indexHash}:${targetHash}` : `full:v${ver}:${targetHash}`;
      ingestSnapshot(state, {game: g, platform: plat, publishedAt, snapshot: snap, prices});
      console.log(`[ok] season=${g} platform=${plat} cards=${prices.length} snap=${snap}`);
    }
  }
}

function readGzipState(statePath) {
  if (!fs.existsSync(statePath)) return {version: 1, markets: {}};
  const buf = fs.readFileSync(statePath);
  if (!buf.length) return {version: 1, markets: {}};
  const jsonText = zlib.gunzipSync(buf).toString("utf8");
  const parsed = JSON.parse(jsonText);
  return parsed && typeof parsed === "object" && parsed.markets ? parsed : {version: 1, markets: {}};
}

function writeGzipStateAtomic(statePath, state) {
  fs.mkdirSync(path.dirname(statePath), {recursive: true});
  const tmp = `${statePath}.tmp`;
  fs.writeFileSync(tmp, zlib.gzipSync(Buffer.from(JSON.stringify(state), "utf8")));
  fs.renameSync(tmp, statePath);
}

function writeSite(state, outDir, games, platforms) {
  const v1Dir = path.join(outDir, "v1");
  fs.mkdirSync(v1Dir, {recursive: true});
  const updatedAt = Date.now();
  const marketsSummary = {};
  for (const g of games) {
    for (const p of platforms) {
      const mKey = `${g}:${p}`;
      const built = buildExport(state, g, p);
      if (built.cardCount === 0 && !state.markets?.[mKey]) continue;
      const platDir = path.join(v1Dir, String(g), p);
      fs.mkdirSync(platDir, {recursive: true});
      for (let i = 0; i < SHARD_COUNT; i += 1) {
        const name = `s${String(i).padStart(2, "0")}.json`;
        fs.writeFileSync(path.join(platDir, name), JSON.stringify(built.shards[i]));
      }
      fs.writeFileSync(path.join(platDir, "fodder.json"), JSON.stringify({
        v: 1,
        game: g,
        platform: p,
        publishedAt: built.publishedAt,
        updatedAt,
        cardCount: built.cardCount
      }));
      marketsSummary[mKey] = {
        publishedAt: built.publishedAt,
        cardCount: built.cardCount,
        updatedAt
      };
    }
  }
  fs.writeFileSync(path.join(v1Dir, "manifest.json"), JSON.stringify({
    version: 1,
    shards: SHARD_COUNT,
    updatedAt,
    markets: marketsSummary
  }, null, 2));
  const marketLines = Object.entries(marketsSummary)
    .map(([k, info]) => `<li><code>${k}</code>: ${info.cardCount} cards · published ${info.publishedAt ? new Date(info.publishedAt).toISOString() : "n/a"}</li>`)
    .join("");
  fs.writeFileSync(path.join(outDir, "index.html"), `<!doctype html><html lang="ru"><head><meta charset="utf-8"><title>Local UT Price History</title></head><body><h1>Local UT — архив цен</h1><p>Shards: ${SHARD_COUNT} · Updated: ${new Date(updatedAt).toISOString()}</p><ul>${marketLines || "<li>No markets collected yet</li>"}</ul></body></html>\n`);
}

function parseArgs(argv) {
  const args = {
    state: "./state/history-state.json.gz",
    out: "./site",
    games: [26, 27],
    platforms: ["ps5", "pc"],
    fixture: null
  };
  for (let i = 0; i < argv.length; i += 1) {
    const a = argv[i];
    if (a === "--state" && argv[i + 1]) args.state = argv[++i];
    else if (a === "--out" && argv[i + 1]) args.out = argv[++i];
    else if (a === "--games" && argv[i + 1]) args.games = argv[++i].split(",").map((v) => Number(v.trim())).filter((n) => Number.isSafeInteger(n) && n > 0);
    else if (a === "--platforms" && argv[i + 1]) args.platforms = argv[++i].split(",").map((v) => v.trim()).filter((p) => p === "pc" || p === "ps5");
    else if (a === "--fixture" && argv[i + 1]) args.fixture = argv[++i];
  }
  return args;
}

export async function runCli(argv = process.argv.slice(2)) {
  const opts = parseArgs(argv);
  const state = readGzipState(opts.state);
  if (opts.fixture) {
    const raw = JSON.parse(fs.readFileSync(opts.fixture, "utf8"));
    const list = Array.isArray(raw) ? raw : (Array.isArray(raw?.snapshots) ? raw.snapshots : [raw]);
    for (const snap of list) {
      const prices = Array.isArray(snap.prices) ? snap.prices : decodeFutgg(snap.indexData ?? null, snap.priceData);
      ingestSnapshot(state, {
        game: snap.game,
        platform: snap.platform,
        publishedAt: snap.publishedAt,
        snapshot: snap.snapshot,
        prices
      });
    }
  } else {
    await collectFromNetwork(state, opts.games, opts.platforms);
  }
  writeGzipStateAtomic(opts.state, state);
  writeSite(state, opts.out, opts.games, opts.platforms);
}

const isEntry = process.argv[1] && path.resolve(process.argv[1]) === path.resolve(fileURLToPath(import.meta.url));
if (isEntry) {
  runCli().catch((err) => {
    console.error(err);
    process.exit(1);
  });
}
ъ
