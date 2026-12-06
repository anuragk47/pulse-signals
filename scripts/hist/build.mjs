// Daily server job: scans the last 30 UTC days of Binance USDT-M futures with the page's own signal code
// (Triggers on push to the dev branch for testing; on main it runs on the schedule.)
// and writes compact per-day event files to data/hist/ for the page to download.
// Data comes from Binance's public archive (data.binance.vision), which is reachable from GitHub runners
// (the live API returns 451 to US IPs). Run: node scripts/hist/build.mjs
import fs from 'node:fs';
import path from 'node:path';
import vm from 'node:vm';
import zlib from 'node:zlib';

const ROOT = path.resolve(path.dirname(new URL(import.meta.url).pathname), '../..');
const OUT = path.join(ROOT, 'data/hist');
const CACHE = process.env.HIST_CACHE || path.join(ROOT, '.cache/binance');
const ARCH = process.env.ARCHIVE_BASE || 'https://data.binance.vision/data/futures/um';
const LIST_BASE = process.env.LIST_BASE || 'https://s3-ap-northeast-1.amazonaws.com/data.binance.vision';
const DAYS = 30, TOPN = +(process.env.TOPN || 120), CONC = 24;
const M5 = 300000, H1 = 3600000, D1 = 86400000;
const ymd = t => new Date(t).toISOString().slice(0, 10);
const ym = t => new Date(t).toISOString().slice(0, 7);
const log = (...a) => console.log(new Date().toISOString().slice(11, 19), ...a);

/* ---------- load the page's signal engine in a sandbox ---------- */
function loadEngine() {
  const html = fs.readFileSync(path.join(ROOT, 'src/app.html'), 'utf8');
  const i = html.lastIndexOf('<script>'), j = html.lastIndexOf('</script>');
  const code = html.slice(i + 8, j);
  const stub = new Proxy(function () {}, { get: (t, k) => k === Symbol.toPrimitive ? () => '' : k === 'then' ? undefined : stub, apply: () => stub, construct: () => stub, set: () => true });
  const store = {};
  const ctx = {
    console: { log() {}, error() {}, warn() {} }, Math, Date, JSON, Promise, Map, Set, Array, Object, Number, String, Symbol, Error, isNaN, parseFloat, parseInt, Infinity, NaN, URL, AbortController,
    setTimeout: () => 0, clearTimeout() {}, setInterval: () => 0, requestAnimationFrame: () => 0, addEventListener() {}, removeEventListener() {},
    fetch: () => Promise.reject(new Error('offline')), WebSocket: function () { return stub },
    localStorage: { getItem: k => store[k] ?? null, setItem: (k, v) => { store[k] = String(v) } },
    document: stub, navigator: stub, Notification: stub, indexedDB: stub, location: stub, history: stub, matchMedia: () => stub,
  };
  ctx.window = ctx; ctx.globalThis = ctx;
  vm.createContext(ctx);
  vm.runInContext(code, ctx);
  return vm.runInContext('({histScan,reResolve,CFG,hKey,STABLE,CODE})', ctx);
}

/* ---------- tiny zip reader + fetch with on-disk cache ---------- */
function unzipFirst(buf) {
  let e = buf.length - 22; while (e >= 0 && buf.readUInt32LE(e) !== 0x06054b50) e--;
  if (e < 0) throw new Error('bad zip');
  const cd = buf.readUInt32LE(e + 16), method = buf.readUInt16LE(cd + 10), csize = buf.readUInt32LE(cd + 20), lho = buf.readUInt32LE(cd + 42);
  const n = buf.readUInt16LE(lho + 26), x = buf.readUInt16LE(lho + 28), data = buf.subarray(lho + 30 + n + x, lho + 30 + n + x + csize);
  return (method === 0 ? data : zlib.inflateRawSync(data)).toString('utf8');
}
async function getBuf(url, tries = 4) {
  for (let k = 0; ; k++) {
    try { const r = await fetch(url); if (r.status === 404) return null; if (!r.ok) throw new Error('HTTP ' + r.status); return Buffer.from(await r.arrayBuffer()) }
    catch (err) { if (k >= tries) throw err; await new Promise(r => setTimeout(r, 800 * (k + 1))) }
  }
}
const MISS = new Set();
async function csv(rel, immutable = true) {   // returns rows (arrays of strings) or null
  const f = path.join(CACHE, rel.replace(/\.zip$/, '.csv'));
  if (fs.existsSync(f)) return parseCsv(fs.readFileSync(f, 'utf8'));
  if (MISS.has(rel)) return null;
  const b = await getBuf(`${ARCH}/${rel}`);
  if (!b) { MISS.add(rel); return null }
  const txt = unzipFirst(b);
  if (immutable) { fs.mkdirSync(path.dirname(f), { recursive: true }); fs.writeFileSync(f, txt) }
  return parseCsv(txt);
}
function parseCsv(t) { return t.split('\n').filter(l => l && /^\d/.test(l)).map(l => l.split(',')) }
async function pool(items, n, fn) { let i = 0; await Promise.all(Array.from({ length: Math.min(n, items.length) }, async () => { while (i < items.length) { const k = i++; try { await fn(items[k], k) } catch (e) { log('error', items[k], e.message) } } })) }

/* ---------- series builders ---------- */
const kl = r => ({ t: +r[0], o: +r[1], h: +r[2], l: +r[3], c: +r[4], v: +r[5], tb: r[9] != null ? +r[9] : null });
function daysBetween(a, b) { const out = []; for (let t = a; t <= b; t += D1) out.push(t); return out }
async function klines(sym, iv, from, to) {   // UTC day starts [from, to]; monthly files for full past months
  const out = [], months = new Set();
  for (const d of daysBetween(from, to)) {
    const m = ym(d), first = Date.parse(m + '-01T00:00:00Z'), next = new Date(first); next.setUTCMonth(next.getUTCMonth() + 1);
    if (first >= from && next.getTime() - D1 <= to && next.getTime() <= Date.now() - 3 * D1) months.add(m);
  }
  const daily = daysBetween(from, to).filter(d => !months.has(ym(d)));
  const parts = [];
  for (const m of months) parts.push(csv(`monthly/klines/${sym}/${iv}/${sym}-${iv}-${m}.zip`).then(r => r || []));
  for (const d of daily) parts.push(csv(`daily/klines/${sym}/${iv}/${sym}-${iv}-${ymd(d)}.zip`).then(r => r || []));
  for (const rows of await Promise.all(parts)) for (const r of rows) out.push(kl(r));
  out.sort((a, b) => a.t - b.t);
  return out.filter((x, i) => !i || x.t !== out[i - 1].t);
}
async function openInterest(sym, from, to) {
  const out = [];
  for (const rows of await Promise.all(daysBetween(from, to).map(d => csv(`daily/metrics/${sym}/${sym}-metrics-${ymd(d)}.zip`).then(r => r || []))))
    for (const r of rows) { const t = Date.parse(r[0].replace(' ', 'T') + 'Z'), v = +r[2]; if (t && v > 0) out.push({ t, v }) }
  return out.sort((a, b) => a.t - b.t);
}
async function funding(sym, from, to) {   // exact monthly archive where it exists, else estimated from the 1h premium index
  const out = [], months = [...new Set(daysBetween(from, to).map(ym))];
  const have = new Set();
  for (const m of months) { const r = await csv(`monthly/fundingRate/${sym}/${sym}-fundingRate-${m}.zip`); if (r) { have.add(m); for (const x of r) out.push({ t: +x[0], r: +x[2] }) } }
  const est = daysBetween(from, to).filter(d => !have.has(ym(d)));
  if (est.length) {
    const prem = [];
    for (const rows of await Promise.all(est.map(d => csv(`daily/premiumIndexKlines/${sym}/1h/${sym}-1h-${ymd(d)}.zip`).then(r => r || []))))
      for (const r of rows) prem.push({ t: +r[0], c: +r[4] });
    prem.sort((a, b) => a.t - b.t);
    for (let k = 0; k < prem.length; k++) {
      const end = prem[k].t + H1; if (end % (8 * H1)) continue;
      const w = prem.filter(p => p.t >= end - 8 * H1 && p.t < end); if (w.length < 6) continue;
      const P = w.reduce((a, p) => a + p.c, 0) / w.length;
      out.push({ t: end, r: P + Math.max(-0.0005, Math.min(0.0005, 0.0001 - P)) });
    }
  }
  return out.sort((a, b) => a.t - b.t);
}

/* ---------- universe ---------- */
async function listSymbols() {
  const syms = []; let marker = '';
  for (;;) {
    const r = await fetch(`${LIST_BASE}?prefix=data/futures/um/daily/klines/&delimiter=/${marker ? '&marker=' + encodeURIComponent(marker) : ''}`);
    const x = await r.text();
    for (const m of x.matchAll(/<Prefix>data\/futures\/um\/daily\/klines\/([A-Z0-9]+)\/<\/Prefix>/g)) syms.push(m[1]);
    const nm = x.match(/<NextMarker>([^<]+)<\/NextMarker>/);
    if (!/<IsTruncated>true/.test(x) || !nm) break; marker = nm[1];
  }
  return syms;
}
async function latestDay() {
  for (let d = Math.floor(Date.now() / D1) * D1 - D1; d > Date.now() - 6 * D1; d -= D1) {
    const r = await fetch(`${ARCH}/daily/klines/BTCUSDT/5m/BTCUSDT-5m-${ymd(d)}.zip`, { method: 'HEAD' });
    if (r.ok) return d;
  }
  throw new Error('no recent archive day');
}

/* ---------- main ---------- */
const E = loadEngine();
const KEY = E.hKey();
const r4 = x => +x.toPrecision(5);
function encode(ev, start) {   // [k, entry, lm, sm, cp, cn, slfL, cL, RL, eL, slfS, cS, RS, eS]
  const o = [(ev[0] - start) / M5, r4(ev[1]), ev[2], ev[3], ev[4], ev[5]];
  for (const q of [6, 10]) { const sl = ev[q]; if (!sl) { o.push(0, 0, 0, 0); continue } o.push(r4(sl / ev[1]), ev[q + 1], ev[q + 1] ? +ev[q + 2].toFixed(3) : 0, ev[q + 1] ? Math.round((ev[q + 3] - ev[0]) / M5) : 0) }
  while (o.length > 6 && o[o.length - 1] === 0 && o.length % 4 === 2) o.splice(-4);
  return o;
}
function decode(x, start) {
  const t = start + x[0] * M5, e = x[1], ev = [t, e, x[2], x[3], x[4], x[5], 0, 0, 0, 0, 0, 0, 0, 0];
  for (const [q, p] of [[6, 6], [10, 10]]) { if (!x[p]) continue; ev[q] = x[p] * e; ev[q + 1] = x[p + 1]; ev[q + 2] = x[p + 2]; ev[q + 3] = x[p + 1] ? t + x[p + 3] * M5 : 0 }
  return ev;
}

async function main() {
  fs.mkdirSync(OUT, { recursive: true });
  const latest = await latestDay();
  const want = daysBetween(latest - (DAYS - 1) * D1, latest);
  let idx = null; try { idx = JSON.parse(fs.readFileSync(path.join(OUT, 'index.json'), 'utf8')) } catch (e) {}
  if (idx && idx.key !== KEY) idx = null;
  const have = new Set((idx?.days || []).map(d => d.date));
  const missing = want.filter(d => !have.has(ymd(d)) || !fs.existsSync(path.join(OUT, ymd(d) + '.json')));
  if (!missing.length && !process.env.FORCE) { log('up to date through', ymd(latest)); return }
  const first = Math.min(...missing);
  log('latest archive day', ymd(latest), '· scanning', missing.length, 'day(s) from', ymd(first));

  // universe: top N USDT perps by quote volume on the latest day
  const all = (await listSymbols()).filter(s => /USDT$/.test(s) && !/_\d+$/.test(s));
  const base = s => s.replace(/USDT$/, ''), clean = b => b.replace(/^1000000|^1000|^1M/, '');
  const cand = all.filter(s => !E.STABLE.has(base(s)) && !E.STABLE.has(clean(base(s))));
  // stock, index and commodity perps (NVDAUSDT, XAUUSDT...) aren't in the page's list: keep bases CoinGecko knows
  let known = null;
  try { const ids = new Set(); for (let pg = 1; pg <= 4; pg++) { const r = await fetch(`https://api.coingecko.com/api/v3/coins/markets?vs_currency=usd&order=market_cap_desc&per_page=250&page=${pg}`); if (!r.ok) throw new Error('CoinGecko ' + r.status); for (const c of await r.json()) ids.add(String(c.symbol).toUpperCase()); await new Promise(r => setTimeout(r, 2500)) } if (ids.size > 500) known = ids } catch (e) { log('CoinGecko unavailable, keeping all symbols:', e.message) }
  const isCoin = s => !known || known.has(base(s)) || known.has(clean(base(s)));
  const vol = {};
  await pool(cand, CONC, async s => { const r = await csv(`daily/klines/${s}/1d/${s}-1d-${ymd(latest)}.zip`); if (r && r[0]) vol[s] = +r[0][7] });
  const syms = Object.keys(vol).filter(isCoin).sort((a, b) => vol[b] - vol[a]).slice(0, known ? TOPN : TOPN + 40);
  log('universe', syms.length, 'symbols, e.g.', syms.slice(0, 8).join(' '));

  const prevDay = first - D1, prevFile = path.join(OUT, ymd(prevDay) + '.json');
  const prev = have.has(ymd(prevDay)) && fs.existsSync(prevFile) ? JSON.parse(fs.readFileSync(prevFile, 'utf8')) : null;
  const perDay = {}; for (const d of missing) perDay[ymd(d)] = {};
  let done = 0;
  await pool(syms, 6, async (sym, rank) => {
    const o = { sym, base: base(sym), rank: rank + 1, tick: 0.0001, mult: 1, liq: [], funding: null };
    [o.bars, o.h1, o.d1, o.oi, o.fh] = await Promise.all([
      klines(sym, '5m', first - 2 * D1, latest), klines(sym, '1h', first - 28 * D1, latest), klines(sym, '1d', latest - 400 * D1, latest),
      openInterest(sym, first - D1, latest), funding(sym, first - 2 * D1, latest)]);
    if (o.bars.length > 400) {
      for (const ev of E.histScan(o, first, latest + D1)) { const ds = Math.floor(ev[0] / D1) * D1, bucket = perDay[ymd(ds)]; if (bucket) (bucket[sym] ||= []).push(encode(ev, ds)) }
      if (prev && prev.ev[sym]) { const evs = prev.ev[sym].map(x => decode(x, prevDay)); E.reResolve(evs, o.bars); prev.ev[sym] = evs.map(ev => encode(ev, prevDay)) }
    }
    if (++done % 20 === 0) log('scanned', done, '/', syms.length);
  });

  // write day files (events keyed by the UTC day of their candle close time) and the index
  const days = (idx?.days || []).filter(d => want.some(w => ymd(w) === d.date) && !perDay[d.date]);
  const ver = Date.now().toString(36);
  for (const d of missing) {
    const date = ymd(d), body = { key: KEY, date, start: d, end: d + D1, ev: perDay[date] || {} };
    // a candle closing exactly at midnight belongs to the next day; drop anything outside [start, end)
    fs.writeFileSync(path.join(OUT, date + '.json'), JSON.stringify(body));
    days.push({ date, start: d, end: d + D1, ver, n: Object.values(body.ev).reduce((a, x) => a + x.length, 0) });
  }
  if (prev) { fs.writeFileSync(prevFile, JSON.stringify(prev)); const e = days.find(x => x.date === prev.date); if (e) e.ver = ver }
  days.sort((a, b) => a.start - b.start);
  for (const f of fs.readdirSync(OUT)) if (/^\d{4}-\d\d-\d\d\.json$/.test(f) && !days.some(d => d.date + '.json' === f)) fs.unlinkSync(path.join(OUT, f));
  fs.writeFileSync(path.join(OUT, 'index.json'), JSON.stringify({ key: KEY, built: Date.now(), end: latest + D1, syms, days }, null, 0));
  log('wrote', missing.length, 'day file(s); index covers', days[0]?.date, '→', days[days.length - 1]?.date);
}
main().catch(e => { console.error(e); process.exit(1) });
