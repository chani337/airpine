import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { on, once } from 'node:events';
import { createInterface } from 'node:readline';
import { after, before, test } from 'node:test';
import { setTimeout as wait } from 'node:timers/promises';
import { WebSocket as WsClient } from 'ws';

const pagesOrigin = 'https://chani337.github.io';
let server, endpoint;
before(async () => {
  // Ask the OS for a free port, so this can run alongside a live dev server.
  server = spawn(process.execPath, ['server.mjs'], {
    cwd: new URL('../', import.meta.url),
    env: { ...process.env, PORT: '0', HOST: '127.0.0.1', ALLOWED_ORIGINS: 'https://custom.example' },
    stdio: ['ignore', 'pipe', 'inherit'],
  });
  const lines = createInterface({ input: server.stdout });
  for await (const line of lines) {
    const port = /http:\/\/[^:]+:(\d+)/.exec(line)?.[1];
    if (!port) continue;
    endpoint = `ws://127.0.0.1:${port}/race`;
    return;
  }
  assert.fail('server.mjs exited before announcing its listening port');
}, { timeout: 5000 });

after(async () => {
  if (server?.exitCode === null && !server.signalCode) {
    const exit = once(server, 'exit');
    server.kill();
    await exit;
  }
}, { timeout: 5000 });

async function client(t) {
  const socket = new WebSocket(endpoint);
  // Capture broadcasts from the start, including those sent before this peer is polled.
  const incoming = on(socket, 'message', { close: ['close'] });
  t.after(() => socket.close());
  await once(socket, 'open');
  return {
    send(type, fields = {}) {
      socket.send(JSON.stringify({ type, ...fields }));
    },
    async read(type) {
      const { value, done } = await incoming.next();
      assert.ok(!done, `connection closed while waiting for ${type}`);
      const message = JSON.parse(value[0].data);
      assert.equal(message.type, type, JSON.stringify(message));
      if (type === 'error') assert.ok(message.message?.trim());
      return message;
    },
    async close() {
      const closed = once(socket, 'close');
      socket.close();
      await closed;
    },
  };
}

const settings = { name: '민준', laps: 3, night: true, tyre: 1 };

async function create(t) {
  const host = await client(t);
  host.send('create', settings);
  const room = await host.read('room');
  assert.equal(room.host, room.id);
  assert.ok(room.code);
  assert.equal(room.laps, settings.laps);
  assert.equal(room.night, settings.night);
  assert.deepEqual(room.players, [{ id: room.id, name: settings.name, slot: 0, tyre: 1 }]);
  return { host, code: room.code, hostId: room.id };
}

async function pair(t) {
  const { host, code, hostId } = await create(t);
  const guest = await client(t);
  guest.send('join', { code, name: 'Racer 2', tyre: 2 });
  const a = await host.read('room');
  const b = await guest.read('room');
  assert.equal(a.id, hostId);
  assert.notEqual(b.id, hostId);
  assert.equal(b.host, hostId);
  assert.equal(b.code, code);
  assert.deepEqual(a.players, b.players);
  assert.deepEqual(b.players[1], { id: b.id, name: 'Racer 2', slot: 1, tyre: 2 });
  return { host, guest, code, hostId, guestId: b.id };
}

test('Pages may connect only to the official Render host by default', { timeout: 5000 }, async t => {
  // The native WebSocket client does not support setting the browser's Origin header.
  function connect(origin, host = new URL(endpoint).host) {
    const socket = new WsClient(endpoint, { origin, headers: { Host: host } });
    t.after(() => socket.close());
    return once(socket, 'open');
  }
  const render = 'airpine.onrender.com';
  await connect(pagesOrigin, render);
  await connect('https://' + render, render);
  await connect('https://custom.example');
  await connect('http://' + new URL(endpoint).host);
  await assert.rejects(connect(pagesOrigin), /Unexpected server response: 403/);
  await assert.rejects(connect('https://other.github.io', render), /Unexpected server response: 403/);
  await assert.rejects(connect(pagesOrigin, render + '.example'), /Unexpected server response: 403/);
});

test('room validation, duplicate names, minimum grid and host permissions', { timeout: 5000 }, async t => {
  const driver = await client(t);
  for (const invalid of [{ name: '   ' }, { laps: 2 }, { tyre: 3 }, { night: 'yes' }]) {
    driver.send('create', { ...settings, ...invalid });
    await driver.read('error');
  }
  const { host, code } = await create(t);
  host.send('start');
  await host.read('error');
  driver.send('join', { code, name: ' 민준 ', tyre: 0 });
  await driver.read('error');
  driver.send('join', { code, name: '  서울_2  ', tyre: 0 });
  assert.equal((await driver.read('room')).players[1].name, '서울_2');
  await host.read('room');
  driver.send('start');
  await driver.read('error');
  host.send('ping', { sent: 42 });
  const pong = await host.read('pong');
  assert.equal(pong.sent, 42);
  assert.ok(Number.isFinite(pong.now));
});

test('lobby host migration and cleanup after the final connection closes', { timeout: 5000 }, async t => {
  const { host, guest, code, guestId } = await pair(t);
  await host.close();
  const room = await guest.read('room');
  assert.equal(room.host, guestId);
  assert.deepEqual(room.players.map(p => p.id), [guestId]);
  await guest.close();
  const late = await client(t);
  late.send('join', { code, name: 'Late', tyre: 1 });
  await late.read('error');
});

test('eight grid positions are unique and an extra entrant cannot displace a driver', { timeout: 5000 }, async t => {
  const { host, code } = await create(t);
  for (let i = 1; i < 8; i++) {
    const driver = await client(t);
    driver.send('join', { code, name: 'Car' + i, tyre: i % 3 });
    const room = await host.read('room');
    assert.equal(new Set(room.players.map(p => p.slot)).size, i + 1);
  }
  const extra = await client(t);
  extra.send('join', { code, name: 'Ninth', tyre: 0 });
  await extra.read('error');
  host.send('start');
  assert.equal((await host.read('start')).players.length, 8);
});

test('synchronised start, telemetry, finishing, host migration and rematch', { timeout: 15000 }, async t => {
  const { host, guest, code, hostId, guestId } = await pair(t);
  const third = await client(t);
  third.send('join', { code, name: 'Racer 3', tyre: 0 });
  const grid = await third.read('room');
  await host.read('room');
  await guest.read('room');
  host.send('start');
  const start = await host.read('start');
  assert.equal(start.at - start.now, 5500);
  assert.deepEqual(start.players, grid.players);
  for (const peer of [guest, third]) assert.equal((await peer.read('start')).at, start.at);

  const late = await client(t);
  late.send('join', { code, name: 'Late', tyre: 0 });
  await late.read('error');
  late.send('create', settings);
  assert.notEqual((await late.read('room')).code, code);
  const car = { x: 17, z: -3, h: .4, speed: 52, steer: -.42, braking: false, drs: true,
    boost: false, tyre: 2, pit: false, prog: 38, penalty: 0, bestLap: null };
  const finish = { penalty: 2, bestLap: 76.2 };
  guest.send('state', { ...car, x: 0 });
  guest.send('finish', finish);
  await guest.read('error');
  await host.close();
  for (const peer of [guest, third]) {
    const left = await peer.read('left');
    assert.equal(left.id, hostId);
    assert.equal(left.host, guestId);
  }

  // Only the actual start countdown needs wall-clock time. All other waits are messages.
  await wait(Math.max(0, start.at - Date.now() + 40));
  guest.send('state', { ...car, speed: 'fast' });
  await guest.read('error');
  guest.send('state', { ...car, id: grid.id, extra: 'ignored' });
  assert.deepEqual(await third.read('state'), { type: 'state', id: guestId, ...car });
  guest.send('finish', { ...finish, penalty: -1 });
  await guest.read('error');
  guest.send('finish', { ...finish, id: grid.id, time: 9876 });
  const result = await guest.read('finish');
  assert.deepEqual(await third.read('finish'), result);
  assert.equal(result.id, guestId);
  assert.equal(result.bestLap, finish.bestLap);
  assert.equal(result.penalty, finish.penalty);
  assert.ok(result.time >= finish.penalty && result.time <= (Date.now() - start.at) / 1000 + finish.penalty + .1);
  guest.send('finish', finish);
  await guest.read('error');
  guest.send('rematch');
  await guest.read('error');
  third.send('finish', { penalty: 0, bestLap: 77 });
  assert.equal((await guest.read('finish')).id, grid.id);
  await third.read('finish');
  third.send('rematch');
  await third.read('error');
  guest.send('rematch');
  for (const peer of [guest, third]) {
    const lobby = await peer.read('room');
    assert.equal(lobby.code, code);
    assert.equal(lobby.host, guestId);
    assert.deepEqual(lobby.players.map(p => p.id), [guestId, grid.id]);
  }
  guest.send('start');
  const again = await guest.read('start');
  assert.ok(again.at > start.at);
  assert.equal((await third.read('start')).at, again.at);
  // A reply must arrive before any unrelated room's traffic.
  late.send('ping', { sent: 11 });
  assert.equal((await late.read('pong')).sent, 11);
});
