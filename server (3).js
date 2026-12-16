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

let nextId = 1;
const clients = new Map();    // id -> client
let queue = [];               // ids waiting for a match
let queueTimer = null, queueEnds = 0;
const rooms = new Map();      // roomId -> room
let nextRoom = 1;
const parties = new Map();     // code -> {code, host, members:Set, map}
function partyCode() { const A = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789'; let c; do { c = ''; for (let i = 0; i < 5; i++) c += A[Math.floor(Math.random() * A.length)]; } while (parties.has(c)); return c; }
function partySend(pt) { const members = [...pt.members].map(id => clients.get(id)).filter(Boolean).map(c => ({ id: c.id, name: c.name, ic: c.ic })); for (const c of members) { const cl = clients.get(c.id); if (cl) send(cl, { t: 'party', code: pt.code, host: pt.host, members, map: pt.map, mode: pt.mode || 'solo', you: cl.id }); } }
function partyLeave(c, quiet) { const pt = c.party && parties.get(c.party); c.party = null; if (!pt) return; pt.members.delete(c.id); if (!quiet) send(c, { t: 'party', code: null }); if (!pt.members.size) { parties.delete(pt.code); return; } if (pt.host === c.id) pt.host = [...pt.members][0]; partySend(pt); }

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

function voteStatus() {
  const v = {}; for (const id of queue) { const c = clients.get(id); if (c && c.vote !== null && c.vote !== undefined) v[c.vote] = (v[c.vote] || 0) + 1; }
  for (const id of queue) { const c = clients.get(id); if (c) send(c, { t: 'votes', v }); }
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
  queueStatus(); voteStatus(); broadcastOnline();
}
function leaveQueue(c) { queue = queue.filter(id => id !== c.id); if (!queue.length && queueTimer) { clearInterval(queueTimer); queueTimer = null; } queueStatus(); }

// ---- team queue: strangers who press 🤝 팀전 are put on the same team (up to 6), AI teams fill the rest ----
let tqueue = [], tqTimer = null, tqEnds = 0; const TEAM_MAX = 6;
function tqStatus() { const left = tqTimer ? Math.max(0, Math.ceil((tqEnds - Date.now()) / 1000)) : WAIT_SEC; for (const id of tqueue) { const c = clients.get(id); if (c) send(c, { t: 'tqueue', n: tqueue.length, max: TEAM_MAX, left }); } }
function tqJoin(c) { if (c.room || tqueue.includes(c.id) || queue.includes(c.id)) return; tqueue.push(c.id); c.state = 'queue';
  if (!tqTimer) { tqEnds = Date.now() + WAIT_SEC * 1000; tqTimer = setInterval(() => { tqStatus(); if (Date.now() >= tqEnds) tqStart(); }, 1000); }
  if (tqueue.length >= TEAM_MAX) tqStart(); tqStatus(); broadcastOnline(); }
function tqLeave(c) { tqueue = tqueue.filter(id => id !== c.id); if (!tqueue.length && tqTimer) { clearInterval(tqTimer); tqTimer = null; } tqStatus(); }
function tqStart() { if (tqTimer) { clearInterval(tqTimer); tqTimer = null; } const ids = tqueue.splice(0, TEAM_MAX).filter(id => clients.has(id)); if (ids.length) makeRoom(ids, undefined, 'team');
  if (tqueue.length) { tqEnds = Date.now() + WAIT_SEC * 1000; tqTimer = setInterval(() => { tqStatus(); if (Date.now() >= tqEnds) tqStart(); }, 1000); } }
function startRoom() {
  if (queueTimer) { clearInterval(queueTimer); queueTimer = null; }
  const ids = queue.splice(0, MAX_ROOM).filter(id => clients.has(id));
  if (!ids.length) return;
  makeRoom(ids);
  if (queue.length) { queueEnds = Date.now() + WAIT_SEC * 1000; queueTimer = setInterval(() => { queueStatus(); if (Date.now() >= queueEnds) startRoom(); }, 1000); }
}
function makeRoom(ids, forcedMap, mode) {
  // map: most votes wins, ties random
  const votes = {}; for (const id of ids) { const v = clients.get(id).vote; if (v !== null && v !== undefined) votes[v] = (votes[v] || 0) + 1; }
  let map = Number.isInteger(forcedMap) ? forcedMap : Math.floor(Math.random() * 6), best = Number.isInteger(forcedMap) ? 1e9 : -1; for (const k in votes) if (votes[k] > best || (votes[k] === best && Math.random() < .5)) { best = votes[k]; map = +k; }
  const room = { id: nextRoom++, map, seed: Math.floor(Math.random() * 1e9), players: new Map(), alive: new Set(), started: Date.now(), over: false, startN: ids.length, mode: mode === 'team' ? 'team' : 'solo' };
  for (const id of ids) { const c = clients.get(id); c.room = room; c.state = 'game'; c.lives = mode === 'team' ? 1 : 2; c.st = null; room.players.set(id, c); room.alive.add(id); }
  rooms.set(room.id, room);
  const plist = ids.map(id => ({ id, name: clients.get(id).name }));
  for (const c of room.players.values()) send(c, { t: 'room', id: room.id, map, seed: room.seed, players: plist, you: c.id, humans: ids.length, max: 50, mode: room.mode });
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
  if (room.mode === 'team') return; // one team of friends: decided on each phone
  if (room.startN > 1 && room.alive.size === 1) {
    room.over = true; const w = [...room.alive][0];
    roomSend(room, { t: 'end', winner: w, name: (clients.get(w) || {}).name });
  }
}

// snapshots
setInterval(() => {
  for (const room of rooms.values()) {
    const ps = [];
    for (const c of room.players.values()) if (c.st) ps.push({ id: c.id, ...c.st });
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
        if (c.room) c.st = { x: +m.x || 0, y: +m.y || 0, z: +m.z || 0, yaw: +m.yaw || 0, pitch: +m.pitch || 0, sp: +m.sp || 0, cr: !!m.cr, h: !!m.h, gun: String(m.gun || '').slice(0, 8), car: m.car ? String(m.car).slice(0, 6) : null, skin: m.skin | 0, hp: +m.hp || 0 };
        break;
      case 'shot': // so others see tracers / hear it
        if (c.room) roomSend(c.room, { t: 'shot', from: c.id, o: m.o, d: m.d, gun: String(m.gun || '').slice(0, 8) }, c); break;
      case 'hit': { // shooter says it hit another person; the victim's phone applies it (so AI / zombie / water damage add up in one place)
        const room = c.room; if (!room || room.over) break;
        const v = room.players.get(m.id); if (!v || !room.alive.has(v.id) || !room.alive.has(c.id)) break;
        const dmg = Math.max(0, Math.min(250, +m.dmg || 0));
        if (c.st && v.st) { const d = Math.hypot(c.st.x - v.st.x, c.st.z - v.st.z); if (d > 900) break; }
        send(v, { t: 'hurt', from: c.id, name: c.name, dmg, head: !!m.head, b: m.b ? 1 : 0 });
        break; }
      case 'died': { // this player died (to a person, AI, water, a fall...)
        const room = c.room; if (!room) break; c.lives = Math.max(0, +m.lives || 0);
        const k = room.players.get(m.killer);
        roomSend(room, { t: 'kill', killer: k ? k.id : null, kname: k ? k.name : String(m.by || '').slice(0, 16), victim: c.id, vname: c.name, lives: c.lives });
        if (c.lives <= 0) { room.alive.delete(c.id); checkWin(room); }
        break; }
      case 'tqueue': tqJoin(c); break;
      case 'untqueue': tqLeave(c); c.state = 'title'; broadcastOnline(); break;
      case 'revive': { // a teammate finished 3 quests: bring these players back (team mode only)
        const room = c.room; if (!room || room.mode !== 'team' || !Array.isArray(m.ids)) break;
        for (const id of m.ids.slice(0, 2)) { const v = room.players.get(id); if (!v || v === c) continue; v.lives = 1; room.alive.add(v.id); send(v, { t: 'revived', by: c.name, x: +m.x || 0, z: +m.z || 0 }); roomSend(room, { t: 'revive_note', id: v.id, name: v.name, by: c.name }); }
        break; }
      case 'vote': if (queue.includes(c.id)) { c.vote = Number.isInteger(m.v) ? m.v : null; voteStatus(); } break;
      case 'ping': send(c, { t: 'pong', tm: m.tm }); break;
      case 'party_create': { partyLeave(c, true); leaveQueue(c); const pt = { code: partyCode(), host: c.id, members: new Set([c.id]), map: null, mode: 'solo' }; parties.set(pt.code, pt); c.party = pt.code; c.state = 'party'; partySend(pt); broadcastOnline(); break; }
      case 'party_join': { const code = String(m.code || '').toUpperCase().trim(); const pt = parties.get(code); if (!pt) { send(c, { t: 'party_err', msg: '그런 방이 없어요' }); break; } if (pt.members.size >= (pt.mode === 'team' ? 6 : MAX_ROOM)) { send(c, { t: 'party_err', msg: '방이 꽉 찼어요' }); break; } partyLeave(c, true); leaveQueue(c); pt.members.add(c.id); c.party = code; c.state = 'party'; partySend(pt); broadcastOnline(); break; }
      case 'party_leave': partyLeave(c); c.state = 'title'; broadcastOnline(); break;
      case 'party_map': { const pt = c.party && parties.get(c.party); if (pt && pt.host === c.id) { pt.map = Number.isInteger(m.map) ? m.map : null; partySend(pt); } break; }
      case 'party_start': { const pt = c.party && parties.get(c.party); if (!pt || pt.host !== c.id) break; const ids = [...pt.members].filter(id => clients.has(id) && !clients.get(id).room); for (const id of ids) { const cl = clients.get(id); cl.party = null; } parties.delete(pt.code); makeRoom(ids, Number.isInteger(pt.map) ? pt.map : undefined, pt.mode); break; }
      case 'party_mode': { const pt = c.party && parties.get(c.party); if (!pt || pt.host !== c.id) break; const md = m.mode === 'team' ? 'team' : 'solo'; if (md === 'team' && pt.members.size > 6) { send(c, { t: 'party_err', msg: '팀전은 6명까지예요' }); break; } pt.mode = md; partySend(pt); break; }
      case 'chat': { // team chat (filtered again on every phone)
        const text = String(m.text || '').replace(/[\u0000-\u001f]/g, '').slice(0, 80).trim(); if (!text) break; const now = Date.now(); if (c.chatT && now - c.chatT < 700) break; c.chatT = now;
        const msg = { t: 'chat', id: c.id, name: c.name, text };
        if (c.room) roomSend(c.room, msg); else if (c.party && parties.get(c.party)) { for (const id of parties.get(c.party).members) { const cl = clients.get(id); if (cl) send(cl, msg); } }
        break; }
    }
  });
  ws.on('close', () => { partyLeave(c, true); leaveQueue(c); tqLeave(c); leaveRoom(c); clients.delete(c.id); broadcastOnline(); });
});

// drop dead connections
setInterval(() => { const now = Date.now(); for (const c of clients.values()) if (now - c.last > 45000) c.ws.terminate(); }, 15000);

server.listen(PORT, () => console.log('LAST ISLAND server on port ' + PORT));
