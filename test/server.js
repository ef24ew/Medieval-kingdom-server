const { WebSocketServer, WebSocket } = require('ws');
const http = require('http');
const crypto = require('crypto');

const PORT = Number(process.env.PORT || 3000);
const server = http.createServer((req, res) => {
  console.log(`[HTTP] ${req.method} ${req.url}`);
  res.writeHead(200, { 'content-type': 'text/plain; charset=utf-8' });
  res.end('Medieval Kingdoms multiplayer lobby server is running.');
});

const wss = new WebSocketServer({ server });
const rooms = new Map();
const clients = new Map();
const alphabet = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';

function makeCode() {
  let code;
  do {
    code = Array.from({ length: 6 }, () => alphabet[Math.floor(Math.random() * alphabet.length)]).join('');
  } while (rooms.has(code));
  return code;
}

function send(ws, obj) {
  if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(obj));
}

function roomView(room) {
  return {
    code: room.code,
    name: room.name,
    visibility: room.visibility,
    maxPlayers: room.maxPlayers,
    started: room.started,
    players: [...room.players.values()].map(p => ({
      id: p.id,
      name: p.name,
      owner: p.id === room.ownerId,
      ready: p.ready
    }))
  };
}

function socketsFor(room) {
  for (const ws of wss.clients) {
    const c = clients.get(ws);
    if (c?.roomCode === room.code) send(ws, { type: 'room_update', room: roomView(room) });
  }
}

function listRooms(ws) {
  send(ws, {
    type: 'room_list',
    rooms: [...rooms.values()]
      .filter(r => r.visibility === 'public' && !r.started && r.players.size < r.maxPlayers)
      .map(r => ({ code: r.code, name: r.name, players: r.players.size, maxPlayers: r.maxPlayers }))
  });
}

function listAll() {
  for (const ws of wss.clients) {
    if (ws.readyState === WebSocket.OPEN) listRooms(ws);
  }
}

function leave(ws) {
  const c = clients.get(ws);
  if (!c?.roomCode) return;
  const room = rooms.get(c.roomCode);
  c.roomCode = null;
  if (!room) return;
  room.players.delete(c.id);
  if (room.players.size === 0) {
    rooms.delete(room.code);
    return;
  }
  if (room.ownerId === c.id) room.ownerId = room.players.keys().next().value;
  socketsFor(room);
}

function fail(ws, message) {
  send(ws, { type: 'error', message });
}

// Log every successful WebSocket upgrade/connection for diagnosis in Render Logs.
wss.on('connection', (ws, req) => {
  console.log(`[WS CONNECTED] path=${req.url} origin=${req.headers.origin || '(none)'}`);
  ws.on('error', err => console.error('[WS CLIENT ERROR]', err.message));
  ws.on('close', (code, reason) => {
    console.log(`[WS CLOSED] code=${code} reason=${reason.toString() || '(empty)'}`);
  });

  const client = { id: crypto.randomBytes(8).toString('hex'), roomCode: null };
  clients.set(ws, client);

  ws.on('message', raw => {
    let msg;
    try {
      msg = JSON.parse(raw.toString());
    } catch {
      return fail(ws, 'Geçersiz mesaj.');
    }

    console.log(`[WS MESSAGE] type=${String(msg.type || '(missing)')}`);
    const name = String(msg.playerName || '').trim().slice(0, 18);

    if (msg.type === 'list_rooms') return listRooms(ws);

    if (msg.type === 'create_room') {
      if (client.roomCode) return fail(ws, 'Önce mevcut odandan ayrıl.');
      if (!name) return fail(ws, 'Oyuncu adı gerekli.');
      const roomName = String(msg.roomName || '').trim().slice(0, 24);
      if (!roomName) return fail(ws, 'Oda adı gerekli.');
      const maxPlayers = Math.max(2, Math.min(8, Number(msg.maxPlayers) || 4));
      const visibility = msg.visibility === 'public' ? 'public' : 'private';
      const code = makeCode();
      const room = {
        code,
        name: roomName,
        visibility,
        maxPlayers,
        ownerId: client.id,
        players: new Map(),
        started: false
      };
      room.players.set(client.id, { id: client.id, name, ready: false });
      rooms.set(code, room);
      client.roomCode = code;
      send(ws, { type: 'room_created', playerId: client.id, room: roomView(room) });
      listAll();
      return;
    }

    if (msg.type === 'join_room') {
      if (client.roomCode) return fail(ws, 'Önce mevcut odandan ayrıl.');
      if (!name) return fail(ws, 'Oyuncu adı gerekli.');
      const code = String(msg.code || '').toUpperCase().replace(/[^A-Z0-9]/g, '');
      const room = rooms.get(code);
      if (!room) return fail(ws, 'Bu oda bulunamadı.');
      if (room.started) return fail(ws, 'Bu maç zaten başladı.');
      if (room.players.size >= room.maxPlayers) return fail(ws, 'Bu oda dolu.');
      room.players.set(client.id, { id: client.id, name, ready: false });
      client.roomCode = code;
      send(ws, { type: 'room_joined', playerId: client.id, room: roomView(room) });
      socketsFor(room);
      listAll();
      return;
    }

    if (msg.type === 'set_ready') {
      const room = rooms.get(client.roomCode);
      if (!room || room.started) return fail(ws, 'Hazırlık durumu değiştirilemiyor.');
      const player = room.players.get(client.id);
      if (!player) return;
      player.ready = !!msg.ready;
      socketsFor(room);
      return;
    }

    if (msg.type === 'start_game') {
      const room = rooms.get(client.roomCode);
      if (!room) return fail(ws, 'Bir odada değilsin.');
      if (room.ownerId !== client.id) return fail(ws, 'Maçı yalnızca oda sahibi başlatabilir.');
      if (room.started) return fail(ws, 'Maç zaten başladı.');
      if (room.players.size < 2 || ![...room.players.values()].every(p => p.ready)) {
        return fail(ws, 'Başlatmak için en az iki oyuncu ve herkesin hazır olması gerekiyor.');
      }
      room.started = true;
      for (const peer of wss.clients) {
        if (clients.get(peer)?.roomCode === room.code) send(peer, { type: 'room_started', room: roomView(room) });
      }
      listAll();
      return;
    }

    if (msg.type === 'leave_room') {
      leave(ws);
      send(ws, { type: 'room_closed' });
      listAll();
    }
  });

  ws.on('close', () => {
    leave(ws);
    clients.delete(ws);
    listAll();
  });
});

// This helps distinguish a request reaching Node from a failure before it reaches Render.
server.on('upgrade', req => {
  console.log(`[WS UPGRADE REQUEST] path=${req.url} host=${req.headers.host || '(none)'} origin=${req.headers.origin || '(none)'}`);
});

server.listen(PORT, '0.0.0.0', () => {
  console.log(`Medieval Kingdoms lobby server listening on ${PORT}`);
});
