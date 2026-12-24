// Player accounts of Win the Prem (runs on Vercel, not in the browser).
//   POST { me, key, d, ev }           from the game: "I am playing", my profile and what happened since the last time
//   POST { admin: 'list' | 'profile' | 'dev' | 'delete' } with the header x-admin-key: only for the owner
// Needs two things in the Vercel project: an Upstash Redis store (Storage tab) and ADMIN_KEY (Environment Variables).
const crypto = require('crypto');

const env = process.env;
const pick = (end) => { const k = Object.keys(env).find((n) => n.endsWith(end) && !n.includes('READ_ONLY') && env[n]); return k ? env[k] : ''; };
const DB = () => ({ url: env.KV_REST_API_URL || env.UPSTASH_REDIS_REST_URL || pick('KV_REST_API_URL') || pick('REDIS_REST_URL'), token: env.KV_REST_API_TOKEN || env.UPSTASH_REDIS_REST_TOKEN || pick('KV_REST_API_TOKEN') || pick('REDIS_REST_TOKEN') });
const YEAR = 365 * 24 * 3600, MONTH = 30 * 24 * 3600, MAX_KEYS = 150000, MIN_KEY = 12, KEEP_EVENTS = 200;
const sha = (s) => crypto.createHash('sha256').update(String(s)).digest();

async function redis(...cmd) {
  const { url, token } = DB();
  const r = await fetch(url, { method: 'POST', headers: { authorization: `Bearer ${token}`, 'content-type': 'application/json' }, body: JSON.stringify(cmd) });
  const j = await r.json();
  if (!r.ok || j.error) throw new Error(j.error || `redis ${r.status}`);
  return j.result;
}

// One step in the database: the first message of an ID stores a fingerprint of that player's secret key,
// later messages with another key are refused. The short entry disappears after a year without playing,
// the profile details and the activity after 30 days.
// KEYS: entry, details, activity · ARGV: entry, now, year, limit, details, month, events to keep, event, event …
const PING = `
local old = redis.call('GET', KEYS[1])
local p = cjson.decode(ARGV[1])
local now = tonumber(ARGV[2])
local start = true
p.f = now
p.m = 0
if old then
  local o = cjson.decode(old)
  if o.h ~= p.h then return 'taken' end
  p.f = o.f
  p.m = o.m or 0
  p.dev = o.dev
  local gap = now - o.t
  if gap >= 0 and gap < 200 then p.m = p.m + gap; start = false end
elseif redis.call('DBSIZE') > tonumber(ARGV[4]) then return 'full' end
p.t = now
redis.call('SET', KEYS[1], cjson.encode(p), 'EX', ARGV[3])
if ARGV[5] ~= '' then redis.call('SET', KEYS[2], ARGV[5], 'EX', ARGV[6]) end
if start then redis.call('LPUSH', KEYS[3], '[' .. now .. ',"on"]') end
for i = 8, #ARGV do redis.call('LPUSH', KEYS[3], ARGV[i]) end
redis.call('LTRIM', KEYS[3], 0, tonumber(ARGV[7]) - 1)
for i = 1, 40 do
  local last = redis.call('LINDEX', KEYS[3], -1)
  if not last or cjson.decode(last)[1] > now - tonumber(ARGV[6]) then break end
  redis.call('RPOP', KEYS[3])
end
redis.call('EXPIRE', KEYS[3], ARGV[6])
if p.dev then return 'dev' end
return 'ok'`;
const DEV = `
local old = redis.call('GET', KEYS[1])
if not old then return 'none' end
local p = cjson.decode(old)
if ARGV[1] == '1' then p.dev = 1 else p.dev = nil end
redis.call('SET', KEYS[1], cjson.encode(p), 'KEEPTTL')
return 'ok'`;

const int = (v, max) => { const n = Math.floor(Number(v)); return Number.isFinite(n) ? Math.min(max, Math.max(0, n)) : 0; };
const text = (v, n) => String(v == null ? '' : v).normalize('NFC').replace(/[\u0000-\u001f\u007f<>]/g, '').trim().slice(0, n);
function cleanPlayer(m) {
  if (!m || typeof m !== 'object') return null;
  const id = String(m.id || '').toUpperCase();
  if (!/^[A-HJ-NP-Z2-9]{8}$/.test(id)) return null;
  const n = String(m.n || '').normalize('NFC').replace(/[^\p{L}\p{M}\p{N} ._'!?+#-]/gu, '').trim().slice(0, 16) || 'Player';
  return { id, n, s: text(m.s, 60), av: int(m.av, 9), lv: int(m.lv, 30), r: int(m.r, 99), w: int(m.w, 1e6), g: int(m.g, 1e6), gl: int(m.gl, 1e6), ty: int(m.ty, 1e4), dr: int(m.dr, 1e4), o: int(m.o, 1e6), l: m.l === 'de' ? 'de' : 'en' };
}

// the profile page of a player: only known fields in sensible ranges
function cleanDetail(d) {
  if (!d || typeof d !== 'object') return '';
  const card = (c) => (Array.isArray(c) ? [text(c[0], 24), int(c[1], 99), text(c[2], 4), text(c[3], 8)] : null);
  const st = d.st && typeof d.st === 'object' ? d.st : {}, cp = d.cp && typeof d.cp === 'object' ? d.cp : null;
  const out = {
    c: int(d.c, 1e9), cl: int(d.cl, 1e5), cn: text(d.cn, 24), f: text(d.f, 10), ch: int(d.ch, 33), h: text(d.h, 28), dv: int(d.dv, 10), xp: int(d.xp, 1e7), ac: int(d.ac, 99),
    xi: (Array.isArray(d.xi) ? d.xi : []).slice(0, 11).map(card),
    st: Object.fromEntries(['games', 'wins', 'draws', 'losses', 'goals', 'clean', 'hat', 'packs', 'toty', 'icon', 'sbc', 'draft', 'online', 'logins'].map((k) => [k, int(st[k], 1e6)])),
    cp: cp ? { n: text(cp.n, 36), no: int(cp.no, 99), tm: text(cp.tm, 28), p: text(cp.p, 4), o: int(cp.o, 99), r: text(cp.r, 10), st: (Array.isArray(cp.st) ? cp.st : []).slice(0, 6).map((v) => int(v, 99)) } : null,
  };
  return JSON.stringify(out);
}
const EVENTS = new Set(['match', 'pack', 'buy', 'list', 'qsell', 'new', 'up', 'del', 'level', 'sbc', 'draft', 'div', 'login', 'ach', 'name', 'evo', 'task']);
function cleanEvents(ev, now) {
  const out = [];
  for (const e of Array.isArray(ev) ? ev.slice(0, 30) : []) {
    if (!Array.isArray(e) || !EVENTS.has(e[1])) continue;
    out.push(JSON.stringify([now - int(e[0], 86400), e[1], ...e.slice(2, 6).map((v) => (typeof v === 'number' ? Math.max(-1e9, Math.min(1e9, Math.round(v) || 0)) : text(v, 40)))]));
  }
  return out;
}

module.exports = async (req, res) => {
  res.setHeader('cache-control', 'no-store');
  if (req.method !== 'POST') return res.status(405).json({ error: 'method' });
  let b; try { b = req.body; } catch (e) { b = null; }
  if (!b || typeof b !== 'object' || JSON.stringify(b).length > 9000) return res.status(400).json({ error: 'body' });
  const hasDb = !!(DB().url && DB().token);
  try {
    if (b.admin) {
      const want = env.ADMIN_KEY || '';
      if (want.length < MIN_KEY) return res.status(503).json({ error: 'setup-key', min: MIN_KEY });
      if (!hasDb) return res.status(503).json({ error: 'setup-db' });
      // ten wrong passwords from one place lock that place out for 15 minutes (only a fingerprint of the address is kept)
      const from = 'wtp:try:' + sha(want + String(req.headers['x-forwarded-for'] || '').split(',')[0]).toString('hex').slice(0, 24);
      if (Number(await redis('GET', from)) >= 10) return res.status(429).json({ error: 'locked' });
      let given = ''; try { given = decodeURIComponent(req.headers['x-admin-key'] || ''); } catch (e) { given = ''; }
      if (!crypto.timingSafeEqual(sha(given), sha(want))) {
        if (Number(await redis('INCR', from)) === 1) await redis('EXPIRE', from, 900);
        await new Promise((r) => setTimeout(r, 600));
        return res.status(401).json({ error: 'password' });
      }
      if (b.admin !== 'list') {
        const id = String(b.id || '').toUpperCase();
        if (!/^[A-Z2-9]{8}$/.test(id)) return res.status(400).json({ error: 'id' });
        const ks = [`wtp:p:${id}`, `wtp:d:${id}`, `wtp:e:${id}`];
        if (b.admin === 'delete') return res.status(200).json({ ok: true, deleted: await redis('DEL', ...ks) });
        if (b.admin === 'dev') return res.status(200).json({ ok: true, r: await redis('EVAL', DEV, 1, ks[0], b.on ? '1' : '0') });
        if (b.admin !== 'profile') return res.status(400).json({ error: 'admin' });
        const [[p, d], ev] = await Promise.all([redis('MGET', ks[0], ks[1]), redis('LRANGE', ks[2], 0, KEEP_EVENTS - 1)]);
        const read = (x) => { try { return typeof x === 'string' ? JSON.parse(x) : x; } catch (e) { return null; } };
        const { h, ...player } = read(p) || {};
        return res.status(200).json({ ok: true, now: Math.floor(Date.now() / 1000), player: p ? player : null, d: read(d), ev: (ev || []).map(read).filter(Array.isArray) });
      }
      const keys = new Set(); let cur = '0';
      do { const [next, ks] = await redis('SCAN', cur, 'MATCH', 'wtp:p:*', 'COUNT', 1000); cur = String(next); ks.forEach((k) => keys.add(k)); } while (cur !== '0');
      const all = [...keys], players = [];
      for (let i = 0; i < all.length; i += 500) for (const s of await redis('MGET', ...all.slice(i, i + 500))) if (s) { const { h, ...p } = typeof s === 'string' ? JSON.parse(s) : s; players.push(p); }
      return res.status(200).json({ ok: true, now: Math.floor(Date.now() / 1000), players });
    }
    if (!hasDb) return res.status(503).json({ error: 'setup-db' });
    const p = cleanPlayer(b.me);
    if (!p || typeof b.key !== 'string' || b.key.length < 16 || b.key.length > 64) return res.status(400).json({ error: 'player' });
    p.h = sha(b.key).toString('hex').slice(0, 32);
    const now = Math.floor(Date.now() / 1000), k = p.id;
    const r = await redis('EVAL', PING, 3, `wtp:p:${k}`, `wtp:d:${k}`, `wtp:e:${k}`, JSON.stringify(p), now, YEAR, MAX_KEYS, cleanDetail(b.d), MONTH, KEEP_EVENTS, ...cleanEvents(b.ev, now));
    const ok = r === 'ok' || r === 'dev';
    return res.status(ok ? 200 : 409).json(r === 'dev' ? { ok, r: 'ok', dev: true } : { ok, r });
  } catch (e) {
    return res.status(502).json({ error: 'database' });
  }
};
