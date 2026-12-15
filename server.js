// LAST ISLAND multiplayer server (WebSocket)
// - who is online (devices, state)
// - matchmaking: players who press "게임 시작" join a room (up to 25 people, the rest are AI on each phone)
// - relays positions 15x per second, shots, hits; the server keeps everyone's HP and decides kills / winner
const http = require('http');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 8080;
const MAX_ROOM = 25;          // real people per match
const WAIT_SEC = 20;          // countdown after the first person queues
const TICK_MS = 66;           // ~15 snapshots per second
const HP_MAX = 200;

let nextId = 1;
const clients = new Map();    // id -> client
let queue = [];               // ids waiting for a match
let queueTimer = null, queueEnds = 0;
const rooms = new Map();      // roomId -> room
let nextRoom = 1;

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'application/json', 'Access-Control-Allow-Origin': '*' });
  res.end(JSON.stringify({ ok: true, game: 'LAST ISLAND', online: clients.size, rooms: rooms.size }));
});
const wss = new WebSocketServer({ server });

const send = (c, m) => { if (c.ws.readyState === 1) c.ws.send(JSON.stringify(m)); };
const pub = c => ({ id: c.id, name: c.name, dev: c.dev, br: c.br, ic: c.ic, s: c.state });
function broadcastOnline() {
  const list = [...clients.values()].map(pub);
  for (const c of clients.values()) send(c, { t: 'online', n: list.length, list, you: c.id });
}

function queueStatus() {
  const left = queueTimer ? Math.max(0, Math.ceil((queueEnds - Date.now()) / 1000)) : WAIT_SEC;
  for (const id of queue) { const c = clients.get(id); if (c) send(c, { t: 'queue', n: queue.length, max: MAX_ROOM, left }); }
}
function joinQueue(c, vote) {
  if (c.room || queue.includes(c.id)) return;
  c.vote = Number.isInteger(vote) ? vote : null;
  queue.push(c.id); c.state = 'queue';
  if (!queueTimer) { queueEnds = Date.now() + WAIT_SEC * 1000; queueTimer = setInterval(() => { queueStatus(); if (Date.now() >= queueEnds) startRoom(); }, 1000); }
  if (queue.length >= MAX_ROOM) startRoom();
  queueStatus(); broadcastOnline();
}
function leaveQueue(c) { queue = queue.filter(id => id !== c.id); if (!queue.length && queueTimer) { clearInterval(queueTimer); queueTimer = null; } queueStatus(); }

function startRoom() {
  if (queueTimer) { clearInterval(queueTimer); queueTimer = null; }
  const ids = queue.splice(0, MAX_ROOM).filter(id => clients.has(id));
  if (!ids.length) return;
  // map: most votes wins, ties random
  const votes = {}; for (const id of ids) { const v = clients.get(id).vote; if (v !== null && v !== undefined) votes[v] = (votes[v] || 0) + 1; }
  let map = Math.floor(Math.random() * 6), best = -1; for (const k in votes) if (votes[k] > best || (votes[k] === best && Math.random() < .5)) { best = votes[k]; map = +k; }
  const room = { id: nextRoom++, map, seed: Math.floor(Math.random() * 1e9), players: new Map(), alive: new Set(), started: Date.now(), over: false };
  for (const id of ids) { const c = clients.get(id); c.room = room; c.state = 'game'; c.hp = HP_MAX; c.lives = 3; c.st = null; room.players.set(id, c); room.alive.add(id); }
  rooms.set(room.id, room);
  const plist = ids.map(id => ({ id, name: clients.get(id).name }));
  for (const c of room.players.values()) send(c, { t: 'room', id: room.id, map, seed: room.seed, players: plist, you: c.id, humans: ids.length, max: 50 });
  if (queue.length) { queueEnds = Date.now() + WAIT_SEC * 1000; queueTimer = setInterval(() => { queueStatus(); if (Date.now() >= queueEnds) startRoom(); }, 1000); }
  broadcastOnline();
}
function roomSend(room, m, except) { for (const c of room.players.values()) if (c !== except) send(c, m); }
function leaveRoom(c) {
  const room = c.room; if (!room) return;
  room.players.delete(c.id); room.alive.delete(c.id); c.room = null; c.state = 'title';
  roomSend(room, { t: 'left', id: c.id });
  checkWin(room);
  if (!room.players.size) rooms.delete(room.id);
}
function checkWin(room) {
  if (room.over) return;
  // people win only against people here; the AI part of the match is decided on each phone
  if (room.players.size > 1 && room.alive.size === 1) {
    room.over = true; const w = [...room.alive][0];
    roomSend(room, { t: 'end', winner: w, name: (clients.get(w) || {}).name });
  }
}

// snapshots
setInterval(() => {
  for (const room of rooms.values()) {
    const ps = [];
    for (const c of room.players.values()) if (c.st) ps.push({ id: c.id, ...c.st, hp: c.hp });
    if (ps.length) roomSend(room, { t: 'snap', ps, tm: Date.now() });
  }
}, TICK_MS);

wss.on('connection', ws => {
  const c = { id: nextId++, ws, name: '플레이어', dev: '기기', br: '', ic: '💻', state: 'title', room: null, alive: true, last: Date.now() };
  clients.set(c.id, c);
  send(c, { t: 'welcome', id: c.id });
  broadcastOnline();
  ws.on('message', raw => {
    let m; try { m = JSON.parse(raw); } catch (e) { return; }
    c.last = Date.now();
    switch (m.t) {
      case 'hello':
        c.name = String(m.name || '플레이어').slice(0, 16); c.dev = String(m.dev || '기기').slice(0, 20); c.br = String(m.br || '').slice(0, 12); c.ic = String(m.ic || '💻').slice(0, 4);
        if (m.s && !c.room && c.state !== 'queue') c.state = String(m.s).slice(0, 10);
        broadcastOnline(); break;
      case 'state': if (!c.room && c.state !== 'queue') { c.state = String(m.s).slice(0, 10); broadcastOnline(); } break;
      case 'queue': joinQueue(c, m.vote); break;
      case 'unqueue': leaveQueue(c); c.state = 'title'; broadcastOnline(); break;
      case 'leave': leaveRoom(c); broadcastOnline(); break;
      case 'st': // own position/pose
        if (c.room) c.st = { x: +m.x || 0, y: +m.y || 0, z: +m.z || 0, yaw: +m.yaw || 0, pitch: +m.pitch || 0, sp: +m.sp || 0, cr: !!m.cr, gun: String(m.gun || '').slice(0, 8), car: m.car || null, skin: m.skin | 0 };
        break;
      case 'shot': // so others see tracers / hear it
        if (c.room) roomSend(c.room, { t: 'shot', from: c.id, o: m.o, d: m.d, gun: String(m.gun || '').slice(0, 8) }, c); break;
      case 'hit': { // shooter says it hit another person; server checks and applies damage
        const room = c.room; if (!room || room.over) break;
        const v = room.players.get(m.id); if (!v || !room.alive.has(v.id) || !room.alive.has(c.id)) break;
        const dmg = Math.max(0, Math.min(250, +m.dmg || 0));
        if (c.st && v.st) { const d = Math.hypot(c.st.x - v.st.x, c.st.z - v.st.z); if (d > 900) break; }
        v.hp -= dmg;
        send(v, { t: 'hurt', from: c.id, name: c.name, dmg, hp: Math.max(0, v.hp) });
        if (v.hp <= 0) {
          v.lives--; roomSend(room, { t: 'kill', killer: c.id, kname: c.name, victim: v.id, vname: v.name, lives: v.lives });
          if (v.lives <= 0) { room.alive.delete(v.id); checkWin(room); } else v.hp = HP_MAX;
        }
        break; }
      case 'died': { // died to AI, water, fall...
        const room = c.room; if (!room) break; c.lives = +m.lives || 0; c.hp = HP_MAX;
        roomSend(room, { t: 'kill', killer: null, kname: String(m.by || '').slice(0, 16), victim: c.id, vname: c.name, lives: c.lives });
        if (c.lives <= 0) { room.alive.delete(c.id); checkWin(room); }
        break; }
      case 'ping': send(c, { t: 'pong', tm: m.tm }); break;
    }
  });
  ws.on('close', () => { leaveQueue(c); leaveRoom(c); clients.delete(c.id); broadcastOnline(); });
});

// drop dead connections
setInterval(() => { const now = Date.now(); for (const c of clients.values()) if (now - c.last > 45000) c.ws.terminate(); }, 15000);

server.listen(PORT, () => console.log('LAST ISLAND server on port ' + PORT));
