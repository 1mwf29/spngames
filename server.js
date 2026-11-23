'use strict';
// Arena Benar Salah - server tanpa dependensi (hanya Node.js bawaan).
// Siswa terhubung lewat Server-Sent Events (server -> HP) dan POST biasa (HP -> server).
const http = require('http');
const fs = require('fs');
const os = require('os');
const path = require('path');
const crypto = require('crypto');

const PORT = +process.env.PORT || 3000;
const PW = String(process.env.GURU_PASSWORD || 'guru123');
const INDEX = path.join(__dirname, 'index.html');

const rooms = new Map(); // nama room -> { clients: Map(id -> klien), hostId }
const RE_ROOM = /^[a-z0-9][a-z0-9_.-]{0,47}$/;
const RE_TOPIC = /^[a-z][a-z0-9_.-]{0,47}$/;
const RE_ID = /^[a-f0-9]{16}$/;
const RE_KEY = /^[A-Za-z_][A-Za-z0-9_-]{0,31}$/;
const MAX_ROOMS = 300;
const MAX_CLIENTS = 150;

function sha(s) { return crypto.createHash('sha256').update(String(s || '')).digest(); }
function pwOk(p) { return crypto.timingSafeEqual(sha(p), sha(PW)); }
function sse(res, ev, data) {
  try { res.write('event: ' + ev + '\ndata: ' + JSON.stringify(data) + '\n\n'); } catch (e) { /* koneksi putus */ }
}
function bcast(room, ev, data, skip) {
  room.clients.forEach(function (c) { if (c.id !== skip) sse(c.res, ev, data); });
}
function readBody(req, cb) {
  let n = 0, over = false; const chunks = [];
  req.on('data', function (d) {
    n += d.length;
    if (n > 8192) { over = true; return; }
    chunks.push(d);
  });
  req.on('end', function () { cb(over ? null : Buffer.concat(chunks).toString('utf8')); });
}
function json(res, code, obj) {
  res.writeHead(code, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' });
  res.end(JSON.stringify(obj || {}));
}
function empty(res, code) { res.writeHead(code); res.end(); }

// batasi percobaan password per alamat IP
const tries = new Map();
function tooMany(ip) {
  const now = Date.now(); let t = tries.get(ip);
  if (!t || now - t.at > 60000) t = { at: now, n: 0 };
  t.n++; tries.set(ip, t);
  return t.n > 10;
}
function clientIp(req) {
  const f = req.headers['x-forwarded-for'];
  return (f ? String(f).split(',')[0].trim() : req.socket.remoteAddress) || '?';
}

function events(req, res, u) {
  const name = u.searchParams.get('room') || '';
  const id = u.searchParams.get('id') || '';
  const host = u.searchParams.get('host') === '1';
  if (!RE_ROOM.test(name) || !RE_ID.test(id)) return json(res, 400);
  if (host) {
    if (tooMany(clientIp(req))) return json(res, 429);
    if (!pwOk(u.searchParams.get('pw'))) return json(res, 403);
  }
  let room = rooms.get(name);
  if (!room) {
    if (rooms.size >= MAX_ROOMS) return json(res, 503);
    room = { clients: new Map(), hostId: null };
    rooms.set(name, room);
  }
  if (host && room.hostId && room.hostId !== id && room.clients.has(room.hostId)) return json(res, 409);
  if (!room.clients.has(id) && room.clients.size >= MAX_CLIENTS) return json(res, 429);

  res.writeHead(200, {
    'Content-Type': 'text/event-stream',
    'Cache-Control': 'no-cache, no-transform',
    'Connection': 'keep-alive',
    'X-Accel-Buffering': 'no'
  });
  res.write('retry: 2000\n\n');
  const old = room.clients.get(id);
  if (old) { try { old.res.end(); } catch (e) { /* abaikan */ } }
  const c = { id: id, res: res, host: host, presence: old ? old.presence : {}, t: 0, n: 0 };
  room.clients.set(id, c);
  if (host) room.hostId = id;

  sse(res, 'hello', { id: id });
  room.clients.forEach(function (o) {
    sse(res, 'join', { id: o.id });
    if (o.id !== id && Object.keys(o.presence).length) sse(res, 'pres', { id: o.id, presence: o.presence });
  });
  if (!old) bcast(room, 'join', { id: id }, id);

  req.on('close', function () {
    if (room.clients.get(id) !== c) return;
    room.clients.delete(id);
    if (room.hostId === id) room.hostId = null;
    bcast(room, 'leave', { id: id });
    if (!room.clients.size) {
      setTimeout(function () {
        if (rooms.get(name) === room && !room.clients.size) rooms.delete(name);
      }, 60000);
    }
  });
}

function post(p, text, res) {
  if (text === null) return json(res, 413);
  let m;
  try { m = JSON.parse(text); } catch (e) { return json(res, 400); }
  if (!m || typeof m !== 'object') return json(res, 400);
  const room = rooms.get(String(m.room || ''));
  const c = room && room.clients.get(String(m.id || ''));
  if (!c) return json(res, 404);
  const now = Date.now();
  if (now - c.t < 1000) c.n++; else { c.t = now; c.n = 1; }
  if (c.n > 120) return json(res, 429);

  if (p === '/send') {
    const topic = String(m.topic || '');
    if (!RE_TOPIC.test(topic)) return json(res, 400);
    if (topic === 'st' && !c.host) return json(res, 403); // hanya guru yang boleh mengatur permainan
    if (JSON.stringify(m.data === undefined ? null : m.data).length > 4096) return json(res, 413);
    bcast(room, 'msg', { topic: topic, data: m.data, from: c.id });
    return empty(res, 204);
  }
  // /presence
  const patch = m.patch;
  if (!patch || typeof patch !== 'object' || Array.isArray(patch)) return json(res, 400);
  const next = {};
  Object.keys(c.presence).forEach(function (k) { next[k] = c.presence[k]; });
  Object.keys(patch).forEach(function (k) {
    if (!RE_KEY.test(k)) return;
    if (patch[k] === null) delete next[k]; else next[k] = patch[k];
  });
  if (JSON.stringify(next).length > 4096) return json(res, 413);
  c.presence = next;
  bcast(room, 'pres', { id: c.id, presence: next }, c.id);
  return empty(res, 204);
}

const server = http.createServer(function (req, res) {
  const u = new URL(req.url, 'http://localhost');
  const p = u.pathname;
  res.setHeader('X-Content-Type-Options', 'nosniff');
  if (req.method === 'GET' && (p === '/' || p === '/index.html')) {
    return fs.readFile(INDEX, function (e, b) {
      if (e) { res.writeHead(500); return res.end('public/index.html tidak ditemukan'); }
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache' });
      res.end(b);
    });
  }
  if (p === '/healthz') { res.writeHead(200); return res.end('ok'); }
  if (req.method === 'POST' && p === '/auth') {
    if (tooMany(clientIp(req))) return json(res, 429);
    return readBody(req, function (t) { return pwOk(t) ? json(res, 200, { ok: 1 }) : json(res, 401, { ok: 0 }); });
  }
  if (req.method === 'GET' && p === '/events') return events(req, res, u);
  if (req.method === 'POST' && (p === '/send' || p === '/presence')) return readBody(req, function (t) { post(p, t, res); });
  res.writeHead(404); res.end('Tidak ditemukan');
});

// jaga koneksi tetap hidup lewat proxy hosting
setInterval(function () {
  rooms.forEach(function (room) {
    room.clients.forEach(function (c) { try { c.res.write(': ping\n\n'); } catch (e) { /* abaikan */ } });
  });
}, 20000);

server.listen(PORT, '0.0.0.0', function () {
  console.log('Seputar PPKn True False jalan di port ' + PORT);
  console.log('  Di laptop ini : http://localhost:' + PORT);
  const nets = os.networkInterfaces();
  Object.keys(nets).forEach(function (k) {
    (nets[k] || []).forEach(function (n) {
      if (n.family === 'IPv4' && !n.internal) console.log('  Di Wi-Fi sama : http://' + n.address + ':' + PORT);
    });
  });
  if (!process.env.GURU_PASSWORD) console.log('  Password guru : guru123 (ganti dengan variabel GURU_PASSWORD)');
});
