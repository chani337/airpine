import { randomInt, randomUUID } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { createServer } from 'node:http';
import { networkInterfaces } from 'node:os';
import { WebSocket, WebSocketServer } from 'ws';

const host = process.env.HOST || '0.0.0.0';
const port = Number(process.env.PORT ?? 3000);
const allowedOrigins = new Set((process.env.ALLOWED_ORIGINS || '').split(',').map(s => s.trim()).filter(Boolean));
const index = readFileSync(new URL('./index.html', import.meta.url));
const rooms = new Map();
const capacity = 8;
const alphabet = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';

const server = createServer((req, res) => {
  res.setHeader('X-Content-Type-Options', 'nosniff');
  res.setHeader('Cache-Control', 'no-cache');
  if (!['GET', 'HEAD'].includes(req.method)) {
    res.writeHead(405, { Allow: 'GET, HEAD' }).end();
    return;
  }
  const path = req.url.split('?')[0];
  if (path === '/' || path === '/index.html') {
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Content-Length': index.length }).end(index);
  } else if (path === '/healthz') {
    res.writeHead(200, { 'Content-Type': 'application/json' }).end('{"ok":true}');
  } else {
    res.writeHead(404).end();
  }
});

const wss = new WebSocketServer({ noServer: true, maxPayload: 2048, perMessageDeflate: false });
server.on('upgrade', (req, socket, head) => {
  const { origin, host } = req.headers;
  // Only the public Render deployment trusts this Pages origin by default.
  const fromPages = host === 'airpine.onrender.com' && origin === 'https://chani337.github.io';
  if (origin !== undefined && !fromPages && !allowedOrigins.has(origin) &&
      origin !== 'http://' + host && origin !== 'https://' + host) {
    return socket.end('HTTP/1.1 403 Forbidden\r\nConnection: close\r\n\r\n');
  }
  if (req.url !== '/race') return socket.end('HTTP/1.1 404 Not Found\r\n\r\n');
  if (wss.clients.size >= 256) return socket.end('HTTP/1.1 503 Service Unavailable\r\n\r\n');
  wss.handleUpgrade(req, socket, head, ws => wss.emit('connection', ws));
});

function send(client, data) {
  const ws = client.ws;
  if (ws.readyState !== WebSocket.OPEN) return;
  // A stalled peer should not accumulate seconds of obsolete frames.
  if (ws.bufferedAmount > 128 * 1024) return ws.terminate();
  ws.send(JSON.stringify(data));
}

function error(client, message) {
  send(client, { type: 'error', message });
}

function broadcast(room, data, skip) {
  for (const member of room.members) {
    if (member !== skip) send(member, data);
  }
}

function roster(room) {
  return room.members.map(({ id, name, slot, tyre }) => ({ id, name, slot, tyre }));
}

function lobby(room) {
  const { code, host, laps, night } = room;
  const players = roster(room);
  for (const client of room.members) {
    send(client, { type: 'room', code, id: client.id, host, laps, night, players });
  }
}

function leave(client) {
  const room = client.room;
  if (!room) return;
  client.room = null;
  room.members.splice(room.members.indexOf(client), 1);
  if (!room.members.length) return rooms.delete(room.code);
  if (room.host === client.id) room.host = room.members[0].id;
  if (!room.at) return lobby(room);
  broadcast(room, { type: 'left', id: client.id, host: room.host });
}

function generateCode() {
  let code;
  do {
    code = Array.from({ length: 6 }, () => alphabet[randomInt(alphabet.length)]).join('');
  } while (rooms.has(code));
  return code;
}

const validTyre = value => [0, 1, 2].includes(value);

function enter(client, msg) {
  const name = typeof msg.name === 'string' ? msg.name.normalize('NFC').trim() : '';
  if (!/^[\p{L}\p{N}\p{M} _-]{1,12}$/u.test(name) || !/[\p{L}\p{N}]/u.test(name)) {
    return error(client, '닉네임은 문자나 숫자를 포함한 1~12자로 입력해 주세요.');
  }
  if (!validTyre(msg.tyre)) return error(client, '출발 타이어를 확인하세요.');
  let room;
  if (msg.type === 'create') {
    if (![1, 3, 5].includes(msg.laps) || typeof msg.night !== 'boolean') {
      return error(client, '레이스 설정을 확인하세요.');
    }
    if (rooms.size >= 100) return error(client, '서버의 방이 가득 찼습니다.');
    room = { code: generateCode(), host: client.id, laps: msg.laps, night: msg.night, members: [], at: 0 };
    rooms.set(room.code, room);
  } else {
    const code = typeof msg.code === 'string' ? msg.code.trim().toUpperCase() : '';
    room = rooms.get(code);
    if (!room) return error(client, '방 코드를 확인하세요.');
    if (room.at) return error(client, '이미 시작된 레이스입니다.');
    if (room.members.length >= capacity) return error(client, '방이 가득 찼습니다.');
    if (room.members.some(m => m.name.toLowerCase() === name.toLowerCase())) {
      return error(client, '이미 사용 중인 닉네임입니다.');
    }
  }
  let slot = 0;
  while (room.members.some(m => m.slot === slot)) slot++;
  Object.assign(client, { room, name, slot, tyre: msg.tyre, finished: false });
  room.members.push(client);
  lobby(room);
}

const within = (v, low, high) => Number.isFinite(v) && v >= low && v <= high;
function validTiming({ penalty, bestLap }) {
  return within(penalty, 0, 3600) && (bestLap === null || within(bestLap, 0.001, 86400));
}

function relay(client, msg) {
  const { x, z, h, speed, steer, braking, drs, boost, tyre, pit, prog, penalty, bestLap } = msg;
  if (!within(x, -800, 800) || !within(z, -600, 600) || !within(h, -10000, 10000) ||
      !within(speed, -120, 120) || !within(steer, -1, 1) || !within(prog, -20000, 20000) ||
      ![braking, drs, boost, pit].every(v => typeof v === 'boolean') || !validTyre(tyre) || !validTiming(msg)) {
    return error(client, '차량 상태 값이 잘못되었습니다.');
  }
  // Never relay caller-supplied identities or additional payload fields.
  broadcast(client.room, {
    type: 'state', id: client.id, x, z, h, speed, steer, braking, drs, boost, tyre, pit, prog, penalty, bestLap
  }, client);
}

function handle(client, msg, now) {
  if (msg?.type === 'ping' && Number.isFinite(msg.sent)) {
    return send(client, { type: 'pong', sent: msg.sent, now });
  }
  const { room } = client;
  if (!room) {
    if (msg?.type === 'create' || msg?.type === 'join') return enter(client, msg);
    return error(client, '먼저 방에 입장하세요.');
  }
  switch (msg?.type) {
    case 'start':
      if (room.host !== client.id) return error(client, '방장만 시작할 수 있습니다.');
      if (room.at) return error(client, '이미 시작되었습니다.');
      if (room.members.length < 2) return error(client, '두 명 이상 모이면 시작할 수 있습니다.');
      room.at = now + 5500;
      return broadcast(room, { type: 'start', players: roster(room), at: room.at, now });
    case 'state':
      if (!room.at || now < room.at || client.finished) return;
      return relay(client, msg);
    case 'finish': {
      if (!room.at || now < room.at || client.finished || !validTiming(msg)) {
        return error(client, '완주 기록을 확인할 수 없습니다.');
      }
      client.finished = true;
      const { penalty, bestLap } = msg;
      const time = (now - room.at) / 1000 + penalty;
      return broadcast(room, { type: 'finish', id: client.id, time, penalty, bestLap });
    }
    case 'rematch':
      if (client.id !== room.host || !room.at || !room.members.every(m => m.finished)) {
        return error(client, '모두 완주한 후 방장이 다시 시작할 수 있습니다.');
      }
      room.at = 0;
      for (const m of room.members) m.finished = false;
      return lobby(room);
    default:
      error(client, '지원하지 않는 요청입니다.');
  }
}

wss.on('connection', ws => {
  const client = { ws, id: randomUUID(), room: null };
  const connected = Date.now();
  let tokens = 60, last = connected;
  ws.alive = true;
  ws.on('pong', () => { ws.alive = true; });
  ws.on('error', () => ws.terminate());
  ws.on('close', () => leave(client));
  ws.on('message', (bytes, binary) => {
    const now = Date.now();
    tokens = Math.min(60, tokens + Math.max(0, now - last) * 0.06);
    last = now;
    if (tokens < 1) return ws.close(1008, 'Rate limit');
    tokens--;
    if (binary) return ws.close(1003, 'Text only');
    let msg;
    try { msg = JSON.parse(bytes.toString()); }
    catch { return error(client, '잘못된 JSON입니다.'); }
    handle(client, msg, now);
  });
  ws.expired = now => !client.room && now - connected > 60000;
});

setInterval(() => {
  const now = Date.now();
  for (const ws of wss.clients) {
    if (!ws.alive || ws.expired(now)) {
      ws.terminate();
    } else if (ws.readyState === WebSocket.OPEN) {
      ws.alive = false;
      ws.ping();
    }
  }
}, 15000).unref();

server.listen(port, host, () => {
  const boundPort = server.address().port;
  const address = host === '0.0.0.0' ? 'localhost' : host.includes(':') ? '[' + host + ']' : host;
  console.log(`Apex Line http://${address}:${boundPort}`);
  if (host === '0.0.0.0') {
    for (const net of Object.values(networkInterfaces()).flat()) {
      if (net && net.family === 'IPv4' && !net.internal) {
        console.log(`LAN http://${net.address}:${boundPort}`);
      }
    }
  }
});
