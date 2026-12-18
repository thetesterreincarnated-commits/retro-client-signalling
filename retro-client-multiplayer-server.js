'use strict';

// RETRO CLIENT Phase 1A WebSocket signalling server.
// Relays WebRTC offers/answers/ICE only; gameplay state travels over direct
// WebRTC DataChannels and is validated by the device acting as game host.
const http = require('node:http');
const crypto = require('node:crypto');
const { WebSocketServer, WebSocket } = require('ws');

const PORT = Number(process.env.PORT || 8787);
const HOST = process.env.HOST || '0.0.0.0';
const MAX_PLAYERS = 8; // Includes the host.
const MAX_ROOMS = 500; // Bound in-memory room growth on a public endpoint.
const CODE_LENGTH = 8;
const CODE_ALPHABET = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
const rooms = new Map();

function send(ws, value) {
  if (ws && ws.readyState === WebSocket.OPEN) {
    try { ws.send(JSON.stringify(value)); return true; } catch (_) {}
  }
  return false;
}
function newCode() {
  let code;
  do {
    const bytes = crypto.randomBytes(CODE_LENGTH);
    code = Array.from(bytes, b => CODE_ALPHABET[b % CODE_ALPHABET.length]).join('').slice(0, CODE_LENGTH);
  } while (rooms.has(code));
  return code;
}
function removeGuest(room, peerId, reason) {
  const guest = room && room.members.get(peerId);
  if (!guest) return;
  room.members.delete(peerId);
  guest.room = null;
  guest.peerId = null;
  send(room.host, { type: 'PEER_LEFT', peerId, reason: reason || 'Player left' });
  try { guest.close(1000, 'Left session'); } catch (_) {}
}
function closeRoom(room, reason, closeHostSocket) {
  if (!room || room.closed) return;
  room.closed = true;
  rooms.delete(room.code); // Invalidates the join code immediately.
  for (const [peerId, guest] of room.members) {
    send(guest, { type: 'SESSION_CLOSED', sessionId: room.sessionId, reason: reason || 'Host disconnected' });
    try { guest.close(4001, 'Host session closed'); } catch (_) {}
    guest.room = null;
    guest.peerId = null;
  }
  room.members.clear();
  if (room.host) {
    send(room.host, { type: 'SESSION_CLOSED', sessionId: room.sessionId, reason: reason || 'Session closed' });
    room.host.room = null;
    room.host.peerId = null;
    if (closeHostSocket) { try { room.host.close(1000, 'Session closed'); } catch (_) {} }
  }
}
function disconnect(ws) {
  const room = ws.room;
  if (!room) return;
  if (ws.peerId === 'host') {
    closeRoom(room, 'Host disconnected. The session has ended.', false);
  } else if (ws.peerId) {
    removeGuest(room, ws.peerId, 'Player signalling connection closed');
  }
}

const healthServer = http.createServer((req, res) => {
  if (req.url === '/health') {
    res.writeHead(200, { 'content-type': 'application/json', 'cache-control': 'no-store' });
    res.end(JSON.stringify({ service: 'retro-client-signalling', status: 'ok', rooms: rooms.size }));
    return;
  }
  res.writeHead(404, { 'content-type': 'text/plain' });
  res.end('RETRO CLIENT signalling service. Use the configured WebSocket endpoint.\n');
});
const wss = new WebSocketServer({ server: healthServer, maxPayload: 32768, perMessageDeflate: false });

wss.on('connection', ws => {
  ws.isAlive = true;
  ws.room = null;
  ws.peerId = null;
  ws.lastMessageAt = 0;
  ws.on('pong', () => { ws.isAlive = true; });
  ws.on('message', raw => {
    const now = Date.now();
    if (now - ws.lastMessageAt < 8) return;
    ws.lastMessageAt = now;
    let msg;
    try { msg = JSON.parse(raw.toString()); } catch (_) { send(ws, { type: 'ERROR', message: 'Invalid signalling message.' }); return; }
    if (!msg || typeof msg.type !== 'string') return;

    if (msg.type === 'CREATE') {
      if (rooms.size >= MAX_ROOMS) { send(ws, { type: 'ERROR', message: 'The signalling server is at its temporary session limit. Try again later.' }); return; }
      if (ws.room) { send(ws, { type: 'ERROR', message: 'This connection already belongs to a session.' }); return; }
      const room = {
        code: newCode(),
        sessionId: crypto.randomUUID(),
        host: ws,
        hostName: String(msg.displayName || 'Host').replace(/[<>\u0000-\u001f]/g, '').slice(0, 20) || 'Host',
        members: new Map(),
        closed: false,
        createdAt: now
      };
      rooms.set(room.code, room);
      ws.room = room;
      ws.peerId = 'host';
      send(ws, { type: 'CREATED', sessionId: room.sessionId, code: room.code, peerId: 'host', maxPlayers: MAX_PLAYERS });
      return;
    }

    if (msg.type === 'JOIN') {
      if (ws.room) { send(ws, { type: 'ERROR', message: 'This connection already belongs to a session.' }); return; }
      const code = String(msg.code || '').toUpperCase().replace(/[^A-Z0-9]/g, '').slice(0, 8);
      const room = rooms.get(code);
      if (!room || room.closed || !room.host || room.host.readyState !== WebSocket.OPEN) {
        send(ws, { type: 'ERROR', message: 'That join code is invalid or the host is offline.' }); return;
      }
      if (room.members.size + 1 >= MAX_PLAYERS) {
        send(ws, { type: 'ERROR', message: 'This session is full (maximum 8 players).'}); return;
      }
      const peerId = crypto.randomUUID().slice(0, 12);
      const displayName = String(msg.displayName || 'Player').replace(/[<>\u0000-\u001f]/g, '').slice(0, 20) || 'Player';
      room.members.set(peerId, ws);
      ws.room = room;
      ws.peerId = peerId;
      send(ws, { type: 'JOINED', sessionId: room.sessionId, peerId, hostPeerId: 'host', hostName: room.hostName, maxPlayers: MAX_PLAYERS });
      send(room.host, { type: 'JOIN_REQUEST', sessionId: room.sessionId, peerId, displayName });
      return;
    }

    if (msg.type === 'SIGNAL') {
      const room = ws.room;
      if (!room || room.closed || !ws.peerId || !msg.signal || typeof msg.signal !== 'object') return;
      const target = ws.peerId === 'host'
        ? room.members.get(String(msg.toPeerId || ''))
        : (String(msg.toPeerId || '') === 'host' ? room.host : null);
      if (!target || target.readyState !== WebSocket.OPEN) return;
      send(target, { type: 'SIGNAL', sessionId: room.sessionId, fromPeerId: ws.peerId, signal: msg.signal });
      return;
    }

    if (msg.type === 'LEAVE') {
      const room = ws.room;
      if (!room) return;
      if (ws.peerId === 'host') closeRoom(room, 'Host closed the session.', true);
      else if (ws.peerId) removeGuest(room, ws.peerId, 'Player left the session');
      return;
    }

    if (msg.type === 'CLOSE_SESSION') {
      const room = ws.room;
      if (room && ws.peerId === 'host') closeRoom(room, 'Host closed the session.', true);
      else send(ws, { type: 'ERROR', message: 'Only the host can close the session.' });
      return;
    }

    send(ws, { type: 'ERROR', message: 'Unsupported signalling message.' });
  });
  ws.on('close', () => disconnect(ws));
  ws.on('error', () => disconnect(ws));
});

const heartbeat = setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) { ws.terminate(); continue; }
    ws.isAlive = false;
    try { ws.ping(); } catch (_) { ws.terminate(); }
  }
}, 30000);

healthServer.listen(PORT, HOST, () => {
  console.log(`RETRO CLIENT signalling server listening on ${HOST}:${PORT}`);
  console.log(`Health check: http://<LAN-SERVER-IP>:${PORT}/health`);
  console.log(`WebSocket URL: ws://<LAN-SERVER-IP>:${PORT}`);
  console.log('Public deployment: place behind a TLS-terminating platform and connect using wss://.');
  console.log('This service handles signalling only; player/world data uses direct WebRTC DataChannels.');
});

function shutdown() {
  clearInterval(heartbeat);
  for (const room of rooms.values()) closeRoom(room, 'Signalling server shutting down.', false);
  wss.close(() => healthServer.close(() => process.exit(0)));
  setTimeout(() => process.exit(1), 2500).unref();
}
process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);
