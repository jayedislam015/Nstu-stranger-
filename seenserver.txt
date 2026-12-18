const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

const PORT = process.env.PORT || 3000;
const EMOJI = ['👍', '❤️', '😂', '😮', '😢'];

const clients = new Map();   // id -> client
const queue = [];            // waiting clients
const blocks = new Map();    // cid -> Set of blocked cids
const reports = [];          // last reports (in memory)
let mid = 0;

const send = (c, o) => { try { c.res.write('data: ' + JSON.stringify(o) + '\n\n'); } catch {} };
const broadcastOnline = () => { const n = clients.size; for (const c of clients.values()) send(c, { type: 'online', n }); };
const blocked = (a, b) => blocks.get(a.cid)?.has(b.cid) || blocks.get(b.cid)?.has(a.cid);
const unqueue = c => { const i = queue.indexOf(c); if (i > -1) queue.splice(i, 1); };

function leave(c) {
  const p = c.partner;
  if (!p) return;
  c.partner = null; p.partner = null;
  c.room = null; p.room = null;
  send(p, { type: 'left' });
}

function find(c) {
  unqueue(c);
  leave(c);
  const i = queue.findIndex(o => o !== c && o.cid !== c.cid && !blocked(c, o));
  if (i === -1) { queue.push(c); send(c, { type: 'waiting' }); return; }
  const o = queue.splice(i, 1)[0];
  const room = { hist: [] };
  c.partner = o; o.partner = c; c.room = room; o.room = room;
  send(c, { type: 'matched' });
  send(o, { type: 'matched' });
}

function addBlock(a, b) {
  if (!blocks.has(a.cid)) blocks.set(a.cid, new Set());
  blocks.get(a.cid).add(b.cid);
}

function action(c, m) {
  const p = c.partner;
  switch (m.type) {
    case 'find': {
      const now = Date.now();
      if (now - (c.lastFind || 0) < 700) return;
      c.lastFind = now;
      find(c); break;
    }
    case 'typing': {
      const now = Date.now();
      if (p && now - (c.lastTyping || 0) > 800) { c.lastTyping = now; send(p, { type: 'typing' }); }
      break;
    }
    case 'msg': {
      if (!p) return;
      const text = String(m.text || '').trim().slice(0, 500);
      if (!text) return;
      const now = Date.now();
      c.times = (c.times || []).filter(t => now - t < 5000);
      if (c.times.length >= 5) { send(c, { type: 'slow' }); return; }
      c.times.push(now);
      const id = ++mid;
      c.room.hist.push({ t: now, from: c.cid.slice(0, 6), text });
      if (c.room.hist.length > 20) c.room.hist.shift();
      const reply = typeof m.reply === 'string' && m.reply ? m.reply.slice(0, 80) : undefined;
      send(p, { type: 'msg', text, mid: id, reply });
      send(c, { type: 'sent', text, mid: id, reply });
      break;
    }
    case 'seen':
      if (p && Number.isInteger(m.mid)) send(p, { type: 'seen', mid: m.mid });
      break;
    case 'react': {
      if (!p || !Number.isInteger(m.mid)) return;
      const emoji = EMOJI.includes(m.emoji) ? m.emoji : '';
      send(c, { type: 'react', mid: m.mid, emoji, by: 'me' });
      send(p, { type: 'react', mid: m.mid, emoji, by: 'them' });
      break;
    }
    case 'block':
      if (!p) return;
      addBlock(c, p); addBlock(p, c);
      leave(c); send(c, { type: 'ended' });
      break;
    case 'report':
      if (!p) return;
      const rec = { at: new Date().toISOString(), by: c.cid.slice(0, 6), against: p.cid.slice(0, 6), last: c.room.hist.slice() };
      reports.push(rec); if (reports.length > 100) reports.shift();
      console.log('REPORT', JSON.stringify(rec));
      addBlock(c, p); addBlock(p, c);
      leave(c); send(c, { type: 'ended' });
      break;
  }
}

process.on('uncaughtException', e => console.error('uncaught', e));
process.on('unhandledRejection', e => console.error('unhandled', e));

const server = http.createServer((req, res) => {
  const url = new URL(req.url, 'http://x');

  if (req.method === 'GET' && (url.pathname === '/' || url.pathname === '/index.html')) {
    fs.readFile(path.join(__dirname, 'index.html'), (err, data) => {
      if (err) { res.writeHead(500); return res.end('index.html not found'); }
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache' });
      res.end(data);
    });
    return;
  }

  if (req.method === 'GET' && url.pathname === '/health') { res.writeHead(200); return res.end('ok'); }

  if (req.method === 'GET' && url.pathname === '/events') {
    res.writeHead(200, {
      'Content-Type': 'text/event-stream',
      'Cache-Control': 'no-cache, no-transform',
      'Connection': 'keep-alive',
      'X-Accel-Buffering': 'no'
    });
    const id = crypto.randomUUID();
    const cid = (url.searchParams.get('cid') || id).slice(0, 64);
    const c = { id, cid, res, partner: null, room: null, times: [] };
    clients.set(id, c);
    send(c, { type: 'hello', id });
    broadcastOnline();
    const ping = setInterval(() => { try { res.write(': ping\n\n'); } catch {} }, 20000);
    req.on('close', () => {
      clearInterval(ping);
      unqueue(c); leave(c); clients.delete(id);
      broadcastOnline();
    });
    return;
  }

  if (req.method === 'POST' && url.pathname === '/action') {
    let body = '';
    req.on('data', d => { body += d; if (body.length > 4096) req.destroy(); });
    req.on('end', () => {
      let m;
      try { m = JSON.parse(body); } catch { res.writeHead(400); return res.end(); }
      const c = clients.get(m.id);
      if (!c) { res.writeHead(404); return res.end(); }
      action(c, m);
      res.writeHead(200); res.end('ok');
    });
    return;
  }

  res.writeHead(404); res.end('Not found');
});

server.listen(PORT, () => console.log('Listening on ' + PORT));
