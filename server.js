'use strict';
// Игровой сервер «Контра: Город».
// Раздаёт страницу игры и пересылает состояние игроков внутри комнат.
// Без сторонних библиотек: нужен только Node.js 18+.

const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

const PORT = Number(process.env.PORT) || 3000;
const PAGE_PATH = path.join(__dirname, 'public', 'index.html');
const MAX_PER_ROOM = 16;      // игроков в одной комнате
const MAX_FRAME = 16 * 1024;  // самое большое сообщение от игрока, байт
const MAX_PRESENCE = 8000;    // самое большое состояние игрока, символов JSON

// Метка в странице говорит игре, что она открыта с этого сервера и онлайн идёт через него.
const loadPage = () => Buffer.from(fs.readFileSync(PAGE_PATH, 'utf8').replace('<!--KONTRA_SERVER-->', '<script>window.KONTRA_SERVER=1</script>'));
let page = loadPage();
fs.watchFile(PAGE_PATH, { interval: 2000 }, () => {
  try { page = loadPage(); } catch (e) { /* оставляем прежнюю */ }
});

const rooms = new Map();   // имя комнаты -> Map(peer -> клиент)
const clients = new Set();
let nextId = 1;

// ---------- HTTP ----------
const server = http.createServer((req, res) => {
  const url = (req.url || '/').split('?')[0];
  if (url === '/' || url === '/index.html') {
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache' });
    res.end(page);
    return;
  }
  if (url === '/healthz') {
    res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
    res.end('ok');
    return;
  }
  if (url === '/stats') {
    const list = [...rooms].map(([name, r]) => ({ room: name, players: r.size }));
    res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
    res.end(JSON.stringify({ online: clients.size, rooms: list }));
    return;
  }
  res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('Не найдено');
});

// ---------- WebSocket: рукопожатие ----------
server.on('upgrade', (req, sock) => {
  const url = (req.url || '').split('?')[0];
  const key = req.headers['sec-websocket-key'];
  if (url !== '/ws' || String(req.headers.upgrade || '').toLowerCase() !== 'websocket' || !key) {
    sock.destroy();
    return;
  }
  const accept = crypto.createHash('sha1').update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64');
  sock.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + accept + '\r\n\r\n');
  sock.setNoDelay(true);
  const c = {
    sock, peer: 'p' + (nextId++).toString(36) + crypto.randomBytes(3).toString('hex'),
    room: null, presence: null, buf: Buffer.alloc(0), frag: [], fragLen: 0,
    last: Date.now(), tokens: 80, tokT: Date.now(), dead: false,
  };
  clients.add(c);
  sock.on('data', (d) => onData(c, d));
  sock.on('close', () => drop(c));
  sock.on('error', () => drop(c));
});

// ---------- WebSocket: кадры ----------
function frame(payload, op = 1) {
  const p = Buffer.isBuffer(payload) ? payload : Buffer.from(payload);
  const n = p.length;
  let h;
  if (n < 126) { h = Buffer.from([0x80 | op, n]); }
  else if (n < 65536) { h = Buffer.alloc(4); h[0] = 0x80 | op; h[1] = 126; h.writeUInt16BE(n, 2); }
  else { h = Buffer.alloc(10); h[0] = 0x80 | op; h[1] = 127; h.writeUInt32BE(0, 2); h.writeUInt32BE(n, 6); }
  return Buffer.concat([h, p]);
}

function write(c, f) {
  // Если игрок не успевает принимать, лишние кадры пропускаем: состояние всё равно придёт следующее.
  if (!c.dead && c.sock.writable && c.sock.writableLength < 512 * 1024) c.sock.write(f);
}

function onData(c, d) {
  if (c.dead) return;
  c.buf = c.buf.length ? Buffer.concat([c.buf, d]) : d;
  c.last = Date.now();
  for (;;) {
    const b = c.buf;
    if (b.length < 2) return;
    const fin = (b[0] & 0x80) !== 0;
    const op = b[0] & 0x0f;
    const masked = (b[1] & 0x80) !== 0;
    let len = b[1] & 0x7f;
    let off = 2;
    if (len === 126) { if (b.length < 4) return; len = b.readUInt16BE(2); off = 4; }
    else if (len === 127) {
      if (b.length < 10) return;
      if (b.readUInt32BE(2) !== 0) return drop(c);
      len = b.readUInt32BE(6); off = 10;
    }
    if (!masked || len > MAX_FRAME) return drop(c);
    if (b.length < off + 4 + len) return;
    const mask = b.subarray(off, off + 4);
    const data = Buffer.allocUnsafe(len);
    for (let i = 0; i < len; i++) data[i] = b[off + 4 + i] ^ mask[i & 3];
    c.buf = b.subarray(off + 4 + len);

    if (op === 8) { write(c, frame(Buffer.alloc(0), 8)); return drop(c); } // закрытие
    if (op === 9) { write(c, frame(data, 10)); continue; }                 // ping -> pong
    if (op === 10) continue;                                                // pong
    if (op === 1 || op === 0) {
      c.frag.push(data); c.fragLen += len;
      if (c.fragLen > MAX_FRAME) return drop(c);
      if (!fin) continue;
      const text = Buffer.concat(c.frag).toString('utf8');
      c.frag = []; c.fragLen = 0;
      onMessage(c, text);
    }
    // двоичные кадры игра не шлёт: пропускаем
  }
}

// ---------- Комнаты ----------
function roomName(s) {
  return String(s || 'main').toLowerCase().replace(/[^a-z0-9_-]/g, '').slice(0, 24) || 'main';
}

function onMessage(c, text) {
  // не больше ~60 сообщений в секунду с одного игрока
  const now = Date.now();
  c.tokens = Math.min(80, c.tokens + (now - c.tokT) * 0.06);
  c.tokT = now;
  if (c.tokens < 1) return;
  c.tokens -= 1;

  let m;
  try { m = JSON.parse(text); } catch (e) { return; }
  if (!m || typeof m !== 'object') return;

  if (m.t === 'hello' && !c.room) {
    const name = roomName(m.room);
    let r = rooms.get(name);
    if (!r) { r = new Map(); rooms.set(name, r); }
    if (r.size >= MAX_PER_ROOM) { write(c, frame(JSON.stringify({ t: 'full' }))); return drop(c); }
    c.room = name;
    r.set(c.peer, c);
    const peers = [...r.values()].filter((o) => o !== c && o.presence).map((o) => [o.peer, o.presence]);
    write(c, frame(JSON.stringify({ t: 'welcome', peer: c.peer, room: name, peers })));
    log(`+ ${c.peer} в комнате «${name}», игроков: ${r.size}`);
    return;
  }

  if (m.t === 'p' && c.room && m.presence && typeof m.presence === 'object' && !Array.isArray(m.presence)) {
    if (text.length > MAX_PRESENCE) return;
    c.presence = m.presence;
    const r = rooms.get(c.room);
    if (!r) return;
    const f = frame(JSON.stringify({ t: 'p', peer: c.peer, presence: m.presence }));
    for (const o of r.values()) if (o !== c) write(o, f);
  }
}

function drop(c) {
  if (c.dead) return;
  c.dead = true;
  clients.delete(c);
  try { c.sock.destroy(); } catch (e) { /* уже закрыт */ }
  const name = c.room;
  c.room = null;
  if (!name) return;
  const r = rooms.get(name);
  if (!r) return;
  r.delete(c.peer);
  const f = frame(JSON.stringify({ t: 'bye', peer: c.peer }));
  for (const o of r.values()) write(o, f);
  if (!r.size) rooms.delete(name);
  log(`- ${c.peer} ушёл из «${name}», осталось: ${r.size}`);
}

// Проверка связи: молчащих больше минуты отключаем
setInterval(() => {
  const now = Date.now();
  const ping = frame(Buffer.alloc(0), 9);
  for (const c of [...clients]) {
    if (now - c.last > 60000) drop(c);
    else write(c, ping);
  }
}, 20000);

function log(s) { console.log(new Date().toISOString().slice(11, 19), s); }

server.listen(PORT, () => log(`Сервер «Контра: Город» запущен: http://localhost:${PORT}`));
