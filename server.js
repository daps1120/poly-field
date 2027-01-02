const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const PORT = Number(process.env.PORT) || 8080;
const INDEX_PATH = path.join(__dirname, 'index.html');

// In-memory room registry (no IP addresses logged or shared between players!)
// rooms: Map<code, { host: ws, sceneId: string, seed: number|null, clients: Map<peerId, { ws, slot }> }>
const rooms = new Map();
let nextPeerSeq = 1;

function sendJson(ws, obj) {
  if (ws && ws.readyState === 1) {
    try { ws.send(JSON.stringify(obj)); } catch (_) {}
  }
}

function pickFreeSlot(room) {
  const used = new Set([1]);
  for (const c of room.clients.values()) used.add(c.slot);
  let s = 2;
  while (used.has(s)) s++;
  return s;
}

function broadcastRoster(room) {
  const count = 1 + room.clients.size;
  sendJson(room.host, { type: 'roster', count });
  for (const c of room.clients.values()) {
    sendJson(c.ws, { type: 'roster', count });
  }
}

function genCode() {
  const chars = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
  for (let attempt = 0; attempt < 200; attempt++) {
    let s = '';
    for (let i = 0; i < 4; i++) s += chars[Math.floor(Math.random() * chars.length)];
    if (!rooms.has(s)) return s;
  }
  return 'DINO';
}

function cleanupSocket(ws) {
  const code = ws._roomCode;
  if (!code) return;
  const room = rooms.get(code);
  if (!room) return;

  if (ws._isHost) {
    for (const c of room.clients.values()) {
      sendJson(c.ws, { type: 'hostLeft' });
      try { c.ws._roomCode = null; } catch (_) {}
    }
    rooms.delete(code);
  } else {
    room.clients.delete(ws._peerId);
    sendJson(room.host, { type: 'peerLeft', id: ws._peerId });
    for (const c of room.clients.values()) {
      sendJson(c.ws, { type: 'peerLeft', id: ws._peerId });
    }
    broadcastRoster(room);
  }
  ws._roomCode = null;
}

const server = http.createServer((req, res) => {
  res.setHeader('Access-Control-Allow-Origin', '*');
  const urlPath = (req.url || '/').split('?')[0];
  if (urlPath === '/healthz') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ ok: true, rooms: rooms.size }));
    return;
  }
  if (urlPath === '/' || urlPath === '/index.html') {
    fs.readFile(INDEX_PATH, (err, data) => {
      if (err) {
        res.writeHead(500);
        res.end('Missing index.html');
        return;
      }
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache' });
      res.end(data);
    });
    return;
  }
  res.writeHead(404);
  res.end('Not found');
});

const wss = new WebSocketServer({ server, path: '/ws' });

wss.on('connection', (ws) => {
  ws._peerId = 'p' + (nextPeerSeq++);
  ws._roomCode = null;
  ws._isHost = false;
  ws.isAlive = true;
  ws.missedPings = 0;

  ws.on('pong', () => { ws.isAlive = true; ws.missedPings = 0; });

  ws.on('message', (raw) => {
    ws.isAlive = true;
    ws.missedPings = 0;
    let msg;
    try { msg = JSON.parse(String(raw)); } catch (_) { return; }
    if (!msg || typeof msg !== 'object') return;

    if (msg.type === 'ping') {
      sendJson(ws, { type: 'pong', t: msg.t || Date.now() });
      return;
    }

    if (msg.type === 'host') {
      cleanupSocket(ws);
      let code = String(msg.code || '').toUpperCase().replace(/[^A-Z0-9]/g, '').slice(0, 4);
      if (code.length !== 4 || rooms.has(code)) code = genCode();
      const room = {
        host: ws,
        sceneId: msg.sceneId || 'lobby',
        seed: msg.seed || null,
        loadout: (msg.loadout && typeof msg.loadout === 'object') ? msg.loadout : null,
        money: Number(msg.money) || 0,
        caught: Array.isArray(msg.caught) ? msg.caught.map(Number) : [],
        stats: (msg.stats && typeof msg.stats === 'object') ? msg.stats : {},
        rcLeaderboard: Array.isArray(msg.rcLeaderboard) ? msg.rcLeaderboard.slice(0, 10) : [],
        trackerBossNum: null,
        ropes: {},
        clients: new Map()
      };
      rooms.set(code, room);
      ws._roomCode = code;
      ws._isHost = true;
      sendJson(ws, { type: 'hosted', code, id: ws._peerId, slot: 1 });
      return;
    }

    if (msg.type === 'join') {
      cleanupSocket(ws);
      const code = String(msg.code || '').toUpperCase().replace(/[^A-Z0-9]/g, '').slice(0, 4);
      const room = rooms.get(code);
      if (!room || !room.host || room.host.readyState !== 1) {
        sendJson(ws, { type: 'joinError', message: `Room "${code}" not found — check the code.` });
        return;
      }
      const slot = pickFreeSlot(room);
      room.clients.set(ws._peerId, { ws, slot });
      ws._roomCode = code;
      ws._isHost = false;
      ws._slot = slot;
      sendJson(ws, {
        type: 'welcome',
        code,
        id: ws._peerId,
        slot,
        sceneId: room.sceneId || 'lobby',
        seed: room.seed,
        loadout: room.loadout,
        money: room.money,
        caught: room.caught,
        stats: room.stats,
        rcLeaderboard: room.rcLeaderboard || [],
        trackerBossNum: room.trackerBossNum,
        ropes: room.ropes
      });
      sendJson(room.host, { type: 'peerJoined', id: ws._peerId, slot });
      broadcastRoster(room);
      return;
    }

    const code = ws._roomCode;
    if (!code) return;
    const room = rooms.get(code);
    if (!room) return;

    if (msg.type === 'tracker') {
      room.trackerBossNum = (msg.bossNum === null || msg.bossNum === undefined) ? null : Number(msg.bossNum);
    }
    if (msg.type === 'ropeState') {
      const rKey = `${msg.kind || 'jeep'}:${Number(msg.idx) || 0}`;
      if (msg.dinoIdx === null || msg.dinoIdx === undefined || msg.dinoIdx < 0) {
        delete room.ropes[rKey];
      } else {
        room.ropes[rKey] = { kind: msg.kind, idx: Number(msg.idx) || 0, dinoIdx: Number(msg.dinoIdx), ropeLen: Number(msg.ropeLen) || 12 };
      }
    }

    if (ws._isHost) {
      if (msg.type === 'scene') {
        room.sceneId = msg.sceneId || 'lobby';
        room.seed = msg.seed || null;
        if (msg.loadout && typeof msg.loadout === 'object') room.loadout = msg.loadout;
        if (room.sceneId === 'lobby') {
          room.trackerBossNum = null;
          room.ropes = {};
        }
      }
      if (msg.type === 'moneySync' && typeof msg.money === 'number') {
        room.money = msg.money;
      }
      if (msg.type === 'trophySync') {
        if (Array.isArray(msg.caught)) room.caught = msg.caught.map(Number);
        if (msg.stats && typeof msg.stats === 'object') room.stats = msg.stats;
      }
      if (msg.type === 'rcLeaderboard' && Array.isArray(msg.board)) {
        room.rcLeaderboard = msg.board.slice(0, 10);
      }
      // Forward Host broadcast messages to all clients
      const payload = { ...msg, id: ws._peerId };
      const encoded = JSON.stringify(payload);
      for (const c of room.clients.values()) {
        if (c.ws.readyState === 1) {
          try { c.ws.send(encoded); } catch (_) {}
        }
      }
    } else {
      const payload = { ...msg, id: ws._peerId, slot: ws._slot };
      if (msg.type === 'pos' || msg.type === 'bball' || msg.type === 'vehState' || msg.type === 'cashIn' || msg.type === 'tracker' || msg.type === 'ropeState' || msg.type === 'revive' || msg.type === 'playerHit' || msg.type === 'megaAttack' || msg.type === 'rcRex') {
        // Relay to Host and all other clients
        const encoded = JSON.stringify(payload);
        if (room.host.readyState === 1) {
          try { room.host.send(encoded); } catch (_) {}
        }
        for (const [cid, c] of room.clients.entries()) {
          if (cid !== ws._peerId && c.ws.readyState === 1) {
            try { c.ws.send(encoded); } catch (_) {}
          }
        }
      } else if (msg.type === 'dartHit' || msg.type === 'exitMission' || msg.type === 'rcScore') {
        sendJson(room.host, payload);
      }
    }
  });

  ws.on('close', () => cleanupSocket(ws));
  ws.on('error', () => cleanupSocket(ws));
});

// Keep idle WebSocket connections alive across load balancers & prune dead ones
const pingInterval = setInterval(() => {
  for (const ws of wss.clients) {
    if (ws.isAlive === false) {
      ws.missedPings = (ws.missedPings || 0) + 1;
      if (ws.missedPings >= 3) {
        cleanupSocket(ws);
        try { ws.terminate(); } catch (_) {}
        continue;
      }
    }
    ws.isAlive = false;
    try { ws.ping(); } catch (_) {}
  }
}, 25000);

wss.on('close', () => clearInterval(pingInterval));

server.listen(PORT, '0.0.0.0', () => {
  console.log(`My Dino Collection relay listening on port ${PORT}`);
});
