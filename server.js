'use strict';

const http = require('node:http');
const crypto = require('node:crypto');
const { WebSocketServer, WebSocket } = require('ws');

const PORT = Number(process.env.PORT || 8080);
const MAX_MESSAGE_BYTES = 128 * 1024;
const MAX_PROFILE_BYTES = 32 * 1024;
const INPUT_RATE_PER_SECOND = 35;
const SNAPSHOT_RATE_PER_SECOND = 30;
const queues = { standard: [], hacked: [] };
const rooms = new Map();
const clients = new Map();

const server = http.createServer((req, res) => {
  if (req.url === '/health' || req.url === '/') {
    const body = JSON.stringify({
      ok: true,
      service: 'football-legend-2027-online',
      queued: { standard: queues.standard.length, hacked: queues.hacked.length },
      activeRooms: rooms.size,
      uptimeSeconds: Math.floor(process.uptime())
    });
    res.writeHead(200, { 'content-type': 'application/json; charset=utf-8', 'cache-control': 'no-store' });
    res.end(body);
    return;
  }
  res.writeHead(404, { 'content-type': 'application/json; charset=utf-8' });
  res.end(JSON.stringify({ ok: false, error: 'not_found' }));
});

const wss = new WebSocketServer({ server, path: '/ws', maxPayload: MAX_MESSAGE_BYTES, perMessageDeflate: false });

function send(client, type, data = {}) {
  if (client && client.readyState === WebSocket.OPEN) {
    client.ws.send(JSON.stringify({ type, ...data }));
  }
}
function safeJson(raw) {
  try { return JSON.parse(raw.toString()); } catch { return null; }
}
function removeFromQueues(client) {
  for (const key of Object.keys(queues)) {
    const i = queues[key].indexOf(client);
    if (i >= 0) queues[key].splice(i, 1);
  }
}
function detachRoom(client, reason = 'peer_disconnected') {
  const roomId = client.roomId;
  if (!roomId) return;
  const room = rooms.get(roomId);
  client.roomId = null;
  client.role = null;
  if (!room) return;
  const peer = room.host === client ? room.guest : room.host;
  if (peer) {
    peer.roomId = null;
    peer.role = null;
    send(peer, 'peer_left', { reason });
  }
  rooms.delete(roomId);
}
function validProfile(profile) {
  if (!profile || typeof profile !== 'object' || Array.isArray(profile)) return false;
  const encoded = JSON.stringify(profile);
  return Buffer.byteLength(encoded, 'utf8') <= MAX_PROFILE_BYTES;
}
function pairPlayers(first, second, careerType) {
  const roomId = crypto.randomUUID();
  const room = {
    id: roomId,
    careerType,
    host: first,
    guest: second,
    config: null,
    ready: new Set(),
    createdAt: Date.now(),
    started: false
  };
  rooms.set(roomId, room);
  first.roomId = roomId; first.role = 'host'; first.careerType = careerType;
  second.roomId = roomId; second.role = 'guest'; second.careerType = careerType;
  send(first, 'matched', { roomId, role: 'host', careerType, opponentProfile: second.profile });
  send(second, 'matched', { roomId, role: 'guest', careerType, opponentProfile: first.profile });
}
function queueClient(client, msg) {
  if (client.roomId) return send(client, 'error', { code: 'already_in_room', message: 'أنت داخل مباراة بالفعل.' });
  const careerType = msg.careerType === 'hacked' ? 'hacked' : msg.careerType === 'standard' ? 'standard' : null;
  if (!careerType) return send(client, 'error', { code: 'invalid_career_type', message: 'نوع المسيرة غير صالح.' });
  if (!validProfile(msg.profile) || msg.profile.careerType !== careerType) return send(client, 'error', { code: 'invalid_profile', message: 'بيانات النادي أو نوع المسيرة غير متطابق.' });
  removeFromQueues(client);
  client.profile = msg.profile;
  client.careerType = careerType;
  const queue = queues[careerType];
  let opponent = null;
  while (queue.length && !opponent) {
    const candidate = queue.shift();
    if (candidate !== client && candidate.readyState === WebSocket.OPEN && !candidate.roomId) opponent = candidate;
  }
  if (opponent) {
    pairPlayers(opponent, client, careerType);
  } else {
    queue.push(client);
    send(client, 'queued', { careerType, position: queue.length });
  }
}
function roomFor(client) {
  return client.roomId ? rooms.get(client.roomId) : null;
}
function peerFor(room, client) {
  return room ? (room.host === client ? room.guest : room.host) : null;
}
function rateAllowed(client, key, maxPerSecond) {
  const now = Date.now();
  const entry = client.rates[key] || { start: now, count: 0 };
  if (now - entry.start >= 1000) { entry.start = now; entry.count = 0; }
  entry.count++;
  client.rates[key] = entry;
  return entry.count <= maxPerSecond;
}

wss.on('connection', (ws, req) => {
  const client = { ws, readyState: WebSocket.OPEN, id: crypto.randomUUID(), roomId: null, role: null, profile: null, rates: {} };
  // Use the actual WebSocket instance for all transport operations.
  Object.defineProperty(client, 'readyState', { get: () => ws.readyState });
  clients.set(ws, client);
  send(client, 'connected', { clientId: client.id, protocol: 1 });

  ws.on('message', (raw) => {
    if (raw.length > MAX_MESSAGE_BYTES) return send(client, 'error', { code: 'message_too_large' });
    const msg = safeJson(raw);
    if (!msg || typeof msg.type !== 'string') return send(client, 'error', { code: 'invalid_message' });

    if (msg.type === 'heartbeat') { send(client, 'heartbeat_ack', { at: Date.now() }); return; }
    if (msg.type === 'queue') return queueClient(client, msg);
    if (msg.type === 'cancel_queue') {
      removeFromQueues(client);
      send(client, 'queue_cancelled');
      return;
    }
    if (msg.type === 'leave') {
      removeFromQueues(client);
      detachRoom(client, 'player_left');
      send(client, 'left_room');
      return;
    }

    const room = roomFor(client);
    if (!room) return send(client, 'error', { code: 'not_in_room' });
    const peer = peerFor(room, client);
    if (!peer || peer.readyState !== WebSocket.OPEN) return send(client, 'error', { code: 'peer_unavailable' });

    if (msg.type === 'match_config') {
      if (client !== room.host || room.started) return send(client, 'error', { code: 'host_only_config' });
      if (!msg.config || typeof msg.config !== 'object' || Buffer.byteLength(JSON.stringify(msg.config), 'utf8') > MAX_PROFILE_BYTES) {
        return send(client, 'error', { code: 'invalid_config' });
      }
      room.config = msg.config;
      send(peer, 'match_config', { config: room.config });
      send(client, 'config_accepted');
      return;
    }
    if (msg.type === 'ready') {
      if (client === room.guest && !room.config) return send(client, 'error', { code: 'waiting_for_host_config' });
      room.ready.add(client.id);
      if (room.ready.has(room.host.id) && room.ready.has(room.guest.id) && !room.started) {
        room.started = true;
        send(room.host, 'match_start', { roomId: room.id, role: 'host', config: room.config });
        send(room.guest, 'match_start', { roomId: room.id, role: 'guest', config: room.config });
      } else {
        send(client, 'ready_ack');
      }
      return;
    }
    if (msg.type === 'input') {
      if (client !== room.guest || !room.started) return send(client, 'error', { code: 'input_not_allowed' });
      if (!rateAllowed(client, 'input', INPUT_RATE_PER_SECOND)) return;
      if (!msg.state || typeof msg.state !== 'object') return;
      send(room.host, 'input', { state: msg.state });
      return;
    }
    if (msg.type === 'snapshot') {
      if (client !== room.host || !room.started) return send(client, 'error', { code: 'snapshot_not_allowed' });
      if (!rateAllowed(client, 'snapshot', SNAPSHOT_RATE_PER_SECOND)) return;
      if (!msg.state || typeof msg.state !== 'object') return;
      const encoded = JSON.stringify(msg.state);
      if (Buffer.byteLength(encoded, 'utf8') > MAX_MESSAGE_BYTES - 512) return;
      send(room.guest, 'snapshot', { state: msg.state });
      return;
    }
    if (msg.type === 'match_event') {
      if (client !== room.host || !room.started) return;
      if (!msg.event || typeof msg.event !== 'object') return;
      send(room.guest, 'match_event', { event: msg.event });
      return;
    }
    if (msg.type === 'finish') {
      if (client !== room.host || !room.started) return;
      send(room.guest, 'match_finished', { result: msg.result || null });
      return;
    }
    send(client, 'error', { code: 'unknown_message_type' });
  });

  ws.on('close', () => {
    removeFromQueues(client);
    detachRoom(client);
    clients.delete(ws);
  });
  ws.on('error', () => {
    removeFromQueues(client);
    detachRoom(client, 'connection_error');
  });
});

const heartbeat = setInterval(() => {
  for (const ws of wss.clients) {
    if (ws.isAlive === false) { ws.terminate(); continue; }
    ws.isAlive = false;
    ws.ping();
  }
}, 25000);
wss.on('connection', ws => {
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });
});

server.listen(PORT, '0.0.0.0', () => {
  console.log(`Football Legend 2027 online server listening on ${PORT}`);
});
server.on('close', () => clearInterval(heartbeat));
process.on('SIGTERM', () => {
  for (const ws of wss.clients) {
    try { ws.close(1012, 'server_restart'); } catch { }
  }
  wss.close(() => server.close());
});
