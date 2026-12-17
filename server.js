// NSTU Stranger: কোনো বাইরের প্যাকেজ লাগে না
const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto');
const users = new Map();   // sessionId -> user
let queue = [];
const blocks = new Map();  // clientId -> Set(clientId)

const send = (u, type, data = {}) => u.res.write(`data: ${JSON.stringify({ type, ...data })}\n\n`);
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

function action(u, { type, text }) {
  const p = u.partner;
  if (type === 'find') find(u);
  else if (type === 'leave') leave(u);
  else if (type === 'msg' && p && typeof text === 'string' && text.trim()) {
    const now = Date.now();
    u.times = u.times.filter(t => now - t < 5000);
    if (u.times.length >= 8) return send(u, 'slow');
    u.times.push(now);
    const clean = text.trim().slice(0, 500);
    for (const x of [u, p]) { x.log.push({ from: u.cid, text: clean }); x.log = x.log.slice(-20); }
    send(p, 'msg', { text: clean }); send(u, 'sent', { text: clean });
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
    send(u, 'hello', { id });
    online();
    const ping = setInterval(() => res.write(': ping\n\n'), 20000);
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
  if (url.pathname === '/') {
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
    return fs.createReadStream(path.join(__dirname, 'index.html')).pipe(res);
  }
  res.writeHead(404); res.end('Not found');
}).listen(process.env.PORT || 3000, () => console.log('running'));
