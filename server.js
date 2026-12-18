// NSTU Stranger: কোনো বাইরের প্যাকেজ লাগে না
const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto');
const users = new Map();   // sessionId -> user
let queue = [];
const blocks = new Map();  // clientId -> Set(clientId)
const VER = 'v6';
const EMOJI = ['👍', '❤️', '😂', '😮', '😢'];
let mid = 0;
process.on('uncaughtException', e => console.error('uncaught', e));
process.on('unhandledRejection', e => console.error('unhandled', e));

const send = (u, type, data = {}) => { try { u.res.write(`data: ${JSON.stringify({ type, ...data })}\n\n`); } catch {} };
const online = () => { for (const u of users.values()) send(u, 'online', { n: users.size }); };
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
  send(u, 'matched'); send(p, 'matched');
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
    const id = ++mid;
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
    users.set(id, u);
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
    return fs.readFile(path.join(__dirname, 'index.html'), (err, data) => {
      if (err) { res.writeHead(500); return res.end('index.html not found'); }
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache' });
      res.end(data);
    });
  }
  if (url.pathname === '/health') { res.writeHead(200); return res.end('ok ' + VER); }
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
