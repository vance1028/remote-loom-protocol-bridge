import assert from 'node:assert/strict';
import { createConnection } from 'node:net';
import { createSocket } from 'node:dgram';
import { once } from 'node:events';
import { readFile } from 'node:fs/promises';
import test from 'node:test';
import { start, frame, consume } from '../tools/bench.mjs';

const host = '127.0.0.1';
const fixture = JSON.parse(await readFile(new URL('../fixtures/station.json', import.meta.url), 'utf8'));
async function open(port, mode) {
  const udp = mode === 'udp';
  const socket = udp ? createSocket('udp4') : createConnection({ port, host });
  const queue = [];
  socket.on(udp ? 'message' : 'data', consume(mode, (message) => queue.push(message)));
  if (!udp) await once(socket, 'connect');
  return {
    socket,
    send(message) {
      const payload = frame(message, mode);
      if (udp) socket.send(payload, port, host);
      else {
        socket.write(payload.subarray(0, 1));
        socket.write(payload.subarray(1));
      }
    },
    async read() {
      const deadline = Date.now() + 2000;
      while (!queue.length && Date.now() < deadline) {
        await new Promise((done) => setTimeout(done, 10));
      }
      assert.ok(queue.length, '终端未返回数据');
      return queue.shift();
    },
    close() { if (udp) socket.close(); else socket.destroy(); },
  };
}

test('现场报文按公布的协议解码并保持原始数据', () => {
  const modes = new Map(fixture.devices.map(([id, mode]) => [id, mode]));
  let last = -1;
  for (const event of fixture.events) {
    const [time, id] = event;
    assert.ok(modes.has(id) && time >= last);
    last = time;
    const mode = modes.get(id);
    const buff = frame(event, mode);
    const actual = [];
    const read = consume(mode, (item) => actual.push(item));
    if (mode === 'udp') read(buff);
    else for (let i = 0; i < buff.length; i += 5) read(buff.subarray(i, i + 5));
    assert.deepEqual(actual, [event]);
  }
});

test('台架允许发新来件、独立断开并读回实际接收', async () => {
  const bench = await start(fixture);
  const [device, mode, boot] = fixture.devices.find((entry) => entry[1] === 'binary');
  const udp = fixture.devices.find((entry) => entry[1] === 'udp')[0];
  const control = await open(bench.addresses.controller, 'line');
  const datagram = await open(bench.addresses.devices[udp].port, 'udp');
  const connect = () => open(bench.addresses.devices[device].port, mode);
  let wire = await connect();
  try {
    datagram.send({ op: 'listen', id: 'listen' });
    assert.equal((await datagram.read()).type, 'hello');
    control.send({ op: 'inject', id: udp, kind: 'local-read', body: { value: 52 } });
    await control.read();
    assert.equal((await datagram.read()).body.value, 52);
    control.send({ op: 'drop-reply', id: device });
    await control.read();
    const closed = once(wire.socket, 'close');
    wire.send({ id: 'a7', op: 'inspect' });
    await closed;
    wire = await connect();
    wire.send({ id: 'history', op: 'history', boot, after: 0 });
    assert.equal((await wire.read()).received[0].id, 'a7');
    const reset = once(wire.socket, 'close');
    control.send({ op: 'restart', id: device });
    assert.equal((await control.read()).boot, boot + 1);
    await reset;
    wire = await connect();
    wire.send({ id: 'new-history', op: 'history', boot, after: 0 });
    const result = await wire.read();
    assert.ok(result.gap);
    assert.deepEqual(result.received, []);
  } finally {
    wire.close();
    datagram.close();
    control.close();
    await bench.close();
  }
});

