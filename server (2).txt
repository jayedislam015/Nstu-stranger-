// NSTU Stranger: কোনো বাইরের প্যাকেজ লাগে না
const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto');
const users = new Map();   // sessionId -> user
let queue = [];
const blocks = new Map();  // clientId -> Set(clientId)
const VER = 'v12';
const EMOJI = ['👍', '❤️', '😂', '😮', '😢'];
let mid = 0;
const stats = { since: new Date(), views: 0, cids: new Set(), peak: 0, matches: 0, messages: 0, reports: 0 };
const buckets = new Map(); // hour -> { chats, msgs }
const hourKey = () => Math.floor(Date.now() / 3600000);
const bump = k => { const h = hourKey(); const b = buckets.get(h) || { chats: 0, msgs: 0 }; b[k]++; buckets.set(h, b); for (const x of buckets.keys()) if (x <= h - 25) buckets.delete(x); };
const sum24 = k => { const h = hourKey(); let n = 0; for (const [x, b] of buckets) if (x > h - 24) n += b[k]; return n; };
const STATS_FILE = path.join(process.env.DATA_DIR || __dirname, 'stats.json');
try {
  const d = JSON.parse(fs.readFileSync(STATS_FILE, 'utf8'));
  stats.since = new Date(d.since); stats.views = d.views | 0; stats.peak = d.peak | 0; stats.matches = d.matches | 0; stats.messages = d.messages | 0; stats.reports = d.reports | 0;
  for (const c of d.cids || []) stats.cids.add(c);
  for (const [k, b] of d.buckets || []) buckets.set(k, b);
} catch {}
const saveStats = () => { try { fs.writeFileSync(STATS_FILE, JSON.stringify({ since: stats.since, views: stats.views, peak: stats.peak, matches: stats.matches, messages: stats.messages, reports: stats.reports, cids: [...stats.cids], buckets: [...buckets] })); } catch {} };
setInterval(saveStats, 30000).unref();
process.on('SIGTERM', async () => { saveStats(); await Promise.race([flush(), new Promise(x => setTimeout(x, 3000))]); process.exit(0); });
// ---------- permanent counters (Upstash Redis REST, optional) ----------
// Written to use very few commands: nothing is sent while idle.
const RURL = process.env.UPSTASH_REDIS_REST_URL, RTOK = process.env.UPSTASH_REDIS_REST_TOKEN;
const redisOn = !!(RURL && RTOK);
const newP = () => ({ views: 0, matches: 0, messages: 0, reports: 0, cids: new Set(), peak: 0 });
let P = newP();
let tot = null, busy = false;
let rstate = redisOn ? 'connecting' : 'off';
const known = new Set();
const PEAK_LUA = "local c=tonumber(redis.call('GET',KEYS[1]) or '0') local n=tonumber(ARGV[1]) if n>c then redis.call('SET',KEYS[1],n) return n end return c";
async function rcall(cmds) {
  const r = await fetch(RURL.replace(/\/$/, '') + '/pipeline', { method: 'POST', headers: { Authorization: 'Bearer ' + RTOK, 'Content-Type': 'application/json' }, body: JSON.stringify(cmds) });
  if (!r.ok) throw new Error('redis http ' + r.status);
  return (await r.json()).map(x => { if (x.error) throw new Error(x.error); return x.result; });
}
async function resync() {
  if (!redisOn || busy) return;
  busy = true;
  try {
    const launch = process.env.LAUNCH_DATE && !isNaN(new Date(process.env.LAUNCH_DATE)) ? new Date(process.env.LAUNCH_DATE) : new Date();
    const res = await rcall([['SETNX', 'st:since', launch.toISOString()], ['MGET', 'st:views', 'st:matches', 'st:messages', 'st:reports', 'st:since', 'st:peak'], ['SCARD', 'cids']]);
    const m = res[1];
    rstate = 'ok';
    tot = { gen: (tot ? tot.gen : 0) + 1, views: +m[0] || 0, matches: +m[1] || 0, messages: +m[2] || 0, reports: +m[3] || 0, since: m[4], peak: +m[5] || 0, unique: +res[2] || 0 };
  } catch (e) { rstate = 'error: ' + e.message; console.error('resync failed:', e.message); }
  busy = false;
}
async function flush() {
  if (!redisOn || busy || !tot) return;
  const d = P;
  if (!(d.views || d.matches || d.messages || d.reports || d.cids.size) && d.peak <= tot.peak) return;
  P = newP(); busy = true;
  try {
    const keys = ['views', 'matches', 'messages', 'reports'].filter(k => d[k]);
    const cmds = keys.map(k => ['INCRBY', 'st:' + k, String(d[k])]);
    const ids = [...d.cids];
    let sadds = 0;
    for (let i = 0; i < ids.length; i += 200) { cmds.push(['SADD', 'cids', ...ids.slice(i, i + 200)]); sadds++; }
    const wantPeak = d.peak > tot.peak;
    if (wantPeak) cmds.push(['EVAL', PEAK_LUA, '1', 'st:peak', String(d.peak)]);
    const res = cmds.length ? await rcall(cmds) : [];
    let i = 0;
    for (const k of keys) { tot[k] += d[k]; i++; }
    for (let s = 0; s < sadds; s++) tot.unique += +res[i++] || 0;
    if (wantPeak) tot.peak = Math.max(tot.peak, +res[i++] || 0);
    rstate = 'ok';
  } catch (e) {
    rstate = 'error: ' + e.message; console.error('flush failed:', e.message);
    for (const k of ['views', 'matches', 'messages', 'reports']) P[k] += d[k];
    for (const c of d.cids) P.cids.add(c);
    P.peak = Math.max(P.peak, d.peak);
  }
  busy = false;
}
function seeCid(c) {
  if (known.has(c)) return;
  known.add(c); stats.cids.add(c);
  if (!redisOn) return;
  if (!tot) { P.cids.add(c); return; }
  const g = tot.gen;
  rcall([['SADD', 'cids', c]]).then(r => { if (tot.gen === g) tot.unique += +r[0] || 0; }).catch(() => P.cids.add(c));
}
const B = k => Math.max(0, parseInt(process.env[k]) || 0);
function totals() {
  const t = rawTotals();
  t.unique += B('BASE_VISITORS'); t.views += B('BASE_VIEWS'); t.matches += B('BASE_CHATS'); t.messages += B('BASE_MESSAGES');
  t.peak = Math.max(t.peak, B('BASE_PEAK'));
  t.unique = Math.max(t.unique, t.peak - B('BASE_PEAK') + B('BASE_VISITORS'), t.online);
  return t;
}
function rawTotals() {
  const base = { online: users.size, chats24: sum24('chats'), msgs24: sum24('msgs') };
  if (redisOn && tot) {
    return { ...base, peak: Math.max(tot.peak, P.peak), unique: tot.unique + P.cids.size, views: tot.views + P.views, matches: tot.matches + P.matches, messages: tot.messages + P.messages,
      reports: tot.reports + P.reports, since: tot.since, permanent: true };
  }
  return { ...base, peak: stats.peak, unique: stats.cids.size, views: stats.views, matches: stats.matches, messages: stats.messages, reports: stats.reports,
    since: stats.since.toISOString(), permanent: false };
}
if (redisOn) { setTimeout(resync, 500); setInterval(resync, 600000).unref(); setInterval(() => { if (!tot) resync(); }, 10000).unref(); setInterval(flush, +process.env.FLUSH_MS || 10000).unref(); }
const okKey = k => { const e = process.env.ADMIN_KEY; if (!e || !k) return false; const h = s => crypto.createHash('sha256').update(String(s)).digest(); return crypto.timingSafeEqual(h(k), h(e)); };
process.on('uncaughtException', e => console.error('uncaught', e));
process.on('unhandledRejection', e => console.error('unhandled', e));

const send = (u, type, data = {}) => { try { u.res.write(`data: ${JSON.stringify({ type, ...data })}\n\n`); } catch {} };
const online = () => { stats.peak = Math.max(stats.peak, users.size); P.peak = Math.max(P.peak, users.size); for (const u of users.values()) send(u, 'online', { n: users.size }); };
const blocked = (a, b) => blocks.get(a.cid)?.has(b.cid) || blocks.get(b.cid)?.has(a.cid);

function leave(u) {
  queue = queue.filter(x => x !== u);
  const p = u.partner;
  u.partner = null;
  if (p) { p.partner = null; send(p, 'left'); }
}
function find(u) {
  leave(u);
  u.log = [];
  const i = queue.findIndex(x => x.cid !== u.cid && !blocked(u, x));
  if (i < 0) { queue.push(u); return send(u, 'waiting'); }
  const p = queue.splice(i, 1)[0];
  u.partner = p; p.partner = u;
  stats.matches++; bump('chats'); P.matches++; send(u, 'matched'); send(p, 'matched');
}

function action(u, data) {
  const { type, text } = data;
  const p = u.partner;
  if (type === 'find') {
    const now = Date.now();
    if (now - (u.lastFind || 0) < 700) return;
    u.lastFind = now;
    find(u);
  }
  else if (type === 'leave') leave(u);
  else if (type === 'msg' && p && typeof text === 'string' && text.trim()) {
    const now = Date.now();
    u.times = u.times.filter(t => now - t < 5000);
    if (u.times.length >= 8) return send(u, 'slow');
    u.times.push(now);
    const clean = text.trim().slice(0, 500);
    const reply = typeof data.reply === 'string' && data.reply ? data.reply.slice(0, 80) : undefined;
    const id = ++mid; stats.messages++; bump('msgs'); P.messages++;
    for (const x of [u, p]) { x.log.push({ from: u.cid, text: clean }); x.log = x.log.slice(-20); }
    send(p, 'msg', { text: clean, mid: id, reply }); send(u, 'sent', { text: clean, mid: id, reply });
  } else if (type === 'typing' && p) {
    const now = Date.now();
    if (now - (u.lastTyping || 0) > 800) { u.lastTyping = now; send(p, 'typing'); }
  } else if (type === 'seen' && p && Number.isInteger(data.mid)) {
    send(p, 'seen', { mid: data.mid });
  } else if (type === 'react' && p && Number.isInteger(data.mid)) {
    const emoji = EMOJI.includes(data.emoji) ? data.emoji : '';
    send(u, 'react', { mid: data.mid, emoji, by: 'me' });
    send(p, 'react', { mid: data.mid, emoji, by: 'them' });
  } else if ((type === 'block' || type === 'report') && p) {
    if (type === 'report') {
      stats.reports++; P.reports++;
      const line = JSON.stringify({ at: new Date().toISOString(), by: u.cid, against: p.cid, chat: u.log });
      console.log('REPORT', line);
      fs.appendFile(path.join(__dirname, 'reports.jsonl'), line + '\n', () => {});
    }
    if (!blocks.has(u.cid)) blocks.set(u.cid, new Set());
    blocks.get(u.cid).add(p.cid);
    leave(u); send(u, 'ended');
  }
}

http.createServer((req, res) => {
  const url = new URL(req.url, 'http://x');
  if (url.pathname === '/events') {
    const id = crypto.randomUUID();
    res.writeHead(200, { 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-cache', 'X-Accel-Buffering': 'no' });
    const u = { res, cid: String(url.searchParams.get('cid') || id).slice(0, 64), partner: null, log: [], times: [] };
    users.set(id, u); seeCid(u.cid);
    send(u, 'hello', { id, ver: VER });
    online();
    const ping = setInterval(() => { try { res.write(': ping\n\n'); } catch {} }, 20000);
    req.on('close', () => { clearInterval(ping); leave(u); users.delete(id); online(); });
    return;
  }
  if (url.pathname === '/action' && req.method === 'POST') {
    let body = '';
    req.on('data', d => { body += d; if (body.length > 4000) req.destroy(); });
    req.on('end', () => {
      try {
        const data = JSON.parse(body), u = users.get(data.id);
        if (!u) { res.writeHead(404); return res.end(); }
        action(u, data);
        res.writeHead(204); res.end();
      } catch { res.writeHead(400); res.end(); }
    });
    return;
  }
  const SITE = 'https://nstu-stranger.onrender.com';
  if (url.pathname === '/' || url.pathname === '/index.html') {
    stats.views++; P.views++;
    return fs.readFile(path.join(__dirname, 'index.html'), (err, data) => {
      if (err) { res.writeHead(500); return res.end('index.html not found'); }
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache' });
      res.end(data);
    });
  }
  if (url.pathname === '/admin') {
    if (!okKey(url.searchParams.get('key'))) { res.writeHead(404); return res.end('Not found'); }
    const t = totals();
    const row = (k, val) => '<tr><td>' + k + '</td><td><b>' + val + '</b></td></tr>';
    const html = '<!doctype html><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><meta name="robots" content="noindex"><title>Admin</title>'
      + '<style>body{font:16px system-ui;background:#0f1226;color:#f3f1ff;padding:20px;max-width:480px;margin:auto}table{width:100%;border-collapse:collapse}td{padding:10px;border-bottom:1px solid #2b3158}td:last-child{text-align:right;color:#ffb547}small{color:#a6a8c7}</style>'
      + '<h2>NSTU Stranger: Admin</h2><table>'
      + row('Online now', t.online) + row('Page visits', t.views) + row('Unique visitors', t.unique)
      + row('Peak online', t.peak) + row('Chats matched', t.matches) + row('Messages sent', t.messages) + row('Reports', t.reports)
      + '</table><p><small>Counting since ' + t.since + '. Storage: ' + (t.permanent ? 'permanent (Redis)' : 'local only (resets on restart or sleep)') + ' | Redis: ' + rstate + '</small></p>';
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-store', 'X-Robots-Tag': 'noindex' });
    return res.end(html);
  }
  if (url.pathname === '/stats.json') {
    const c = url.searchParams.get('c');
    if (c && /^[\w-]{8,64}$/.test(c)) seeCid(c);
    if (redisOn && !tot) { res.writeHead(200, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' }); return res.end('{"pending":true}'); }
    const t = totals();
    res.writeHead(200, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' });
    return res.end(JSON.stringify({ online: t.online, peak: t.peak, unique: t.unique, chats: t.matches, msgs: t.messages, chats24: t.chats24, msgs24: t.msgs24, since: t.since }));
  }
  if (url.pathname === '/health') { res.writeHead(200); return res.end('ok ' + VER + ' redis=' + rstate); }
  if (url.pathname === '/robots.txt') {
    res.writeHead(200, { 'Content-Type': 'text/plain' });
    return res.end('User-agent: *\nAllow: /\nSitemap: ' + SITE + '/sitemap.xml\n');
  }
  if (url.pathname === '/sitemap.xml') {
    res.writeHead(200, { 'Content-Type': 'application/xml' });
    return res.end('<?xml version="1.0" encoding="UTF-8"?><urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9"><url><loc>' + SITE + '/</loc></url></urlset>');
  }
  if (/^\/google[a-z0-9]+\.html$/.test(url.pathname)) {
    return fs.readFile(path.join(__dirname, url.pathname.slice(1)), (err, data) => {
      if (err) { res.writeHead(404); return res.end('Not found'); }
      res.writeHead(200, { 'Content-Type': 'text/html' }); res.end(data);
    });
  }
  res.writeHead(404); res.end('Not found');
}).listen(process.env.PORT || 3000, () => console.log('running'));
