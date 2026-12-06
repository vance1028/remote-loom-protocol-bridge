import { createServer } from 'node:net';
import { createSocket } from 'node:dgram';
import { readFile } from 'node:fs/promises';
import { once } from 'node:events';
import { pathToFileURL } from 'node:url';

const host = '127.0.0.1';
const limit = 16384;

export function frame(message, mode) {
  const body = Buffer.from(JSON.stringify(message), 'utf8');
  if (body.length > limit) throw new RangeError('设备报文超长');
  if (mode === 'udp') return body;
  if (mode === 'line') return Buffer.concat([body, Buffer.from('\n')]);
  const length = Buffer.alloc(2);
  length.writeUInt16BE(body.length);
  return Buffer.concat([length, body]);
}

export function consume(mode, handle) {
  if (mode === 'udp') return (packet) => handle(JSON.parse(packet));
  let pending = Buffer.alloc(0);
  return (block) => {
    pending = Buffer.concat([pending, block]);
    while (pending.length) {
      const offset = mode === 'binary' ? 2 : 0;
      if (pending.length < offset) return;
      const end = offset ? offset + pending.readUInt16BE() : pending.indexOf(10);
      if (end > limit + offset || (end < 0 && pending.length > limit)) {
        throw new RangeError('设备报文超长');
      }
      const next = end + (offset ? 0 : 1);
      if (end < 0 || pending.length < next) return;
      const line = pending.subarray(offset, end);
      pending = pending.subarray(next);
      if (line.length) handle(JSON.parse(line));
    }
  };
}

async function bind(mode, handler) {
  if (mode === 'udp') {
    const udp = createSocket('udp4');
    const subscribers = new Set();
    udp.on('message', (buffer, address) => {
      if (address.address !== host) return;
      try {
        const message = JSON.parse(buffer);
        if (message.op === 'listen') subscribers.add(address.port);
        handler(message, (value) => udp.send(frame(value, mode), address.port, host),
          () => subscribers.delete(address.port));
      } catch {
        // 终端忽略无效数据报。
      }
    });
    udp.bind(0, host);
    await once(udp, 'listening');
    return {
      port: udp.address().port,
      push(value) { for (const port of subscribers) udp.send(frame(value, mode), port, host); },
      closeConnections() { subscribers.clear(); },
      close() { return new Promise((done) => udp.close(done)); },
    };
  }
  const peers = new Set();
  const tcp = createServer((connection) => {
    peers.add(connection);
    connection.on('error', () => {});
    connection.once('close', () => peers.delete(connection));
    const read = consume(mode, (message) =>
      handler(message, (value) => connection.write(frame(value, mode)), () => connection.destroy()));
    connection.on('data', (block) => {
      try { read(block); } catch { connection.destroy(); }
    });
  });
  tcp.listen(0, host);
  await once(tcp, 'listening');
  return {
    port: tcp.address().port,
    push(value) { for (const peer of peers) peer.write(frame(value, mode)); },
    closeConnections() { for (const peer of peers) peer.destroy(); },
    close() {
      this.closeConnections();
      return new Promise((done) => tcp.close(done));
    },
  };
}

export async function start(fixture) {
  const active = new Map();
  const requests = [];
  let now = 0;
  let nextEvent = 0;

  for (const [id, mode, boot] of fixture.devices) {
    const device = { boot, log: [], accepted: new Map(), position: 0, online: true, cutReply: false };
    device.channel = await bind(mode, (command, send, close) => {
      if (!device.online) return close();
      const meta = { id: command.id, device: id, boot: device.boot };
      if (command.op === 'hello' || command.op === 'listen') {
        send({ ...meta, type: 'hello' });
        return;
      }
      if (command.op === 'history') {
        const after = command.after ?? 0;
        const current = (command.boot ?? device.boot) === device.boot;
        const first = device.log[0]?.position ?? device.position + 1;
        send({ ...meta, type: 'history', gap: !current || after + 1 < first,
          events: current ? device.log.filter((item) => item.position > after) : [],
          received: current ? [...device.accepted.values()] : [] });
        return;
      }
      if (typeof command.id !== 'string' || !command.id || typeof command.op !== 'string') return;
      if (device.accepted.has(command.id)) {
        send(device.accepted.get(command.id));
        return;
      }
      const reply = { ...meta, type: 'received', at: now };
      device.accepted.set(command.id, reply);
      if (device.accepted.size > 3) device.accepted.delete(device.accepted.keys().next().value);
      requests.push({ ...meta, at: now, command });
      if (device.cutReply) {
        device.cutReply = false;
        close();
      } else send(reply);
    });
    active.set(id, device);
  }

  function emit(at, id, kind, body) {
    const device = active.get(id);
    const message = { at, device: id, boot: device.boot, position: ++device.position, kind, body };
    device.log.push(message);
    if (device.log.length > 6) device.log.shift();
    if (device.online) device.channel.push(message);
  }

  const controller = await bind('line', (input, send) => {
    const { op, id } = input;
    if (op === 'advance' && Number.isInteger(input.to) && input.to >= now) {
      while (nextEvent < fixture.events.length && fixture.events[nextEvent][0] <= input.to) {
        emit(...fixture.events[nextEvent++]);
      }
      now = input.to;
      send({ op, at: now });
      return;
    }
    if (op === 'requests') {
      send({ op, requests });
      return;
    }
    const device = active.get(id);
    if (!device) {
      send({ op, error: '未知设备' });
      return;
    }
    switch (op) {
      case 'inject': emit(now, id, input.kind, input.body); break;
      case 'drop-reply': device.cutReply = true; break;
      case 'isolate':
        device.online = false;
        device.channel.closeConnections();
        break;
      case 'connect': device.online = true; break;
      case 'restart':
        device.boot += 1;
        device.log.length = 0;
        device.accepted.clear();
        device.position = 0;
        device.cutReply = false;
        device.channel.closeConnections();
        break;
      default: send({ op, error: '未知动作' }); return;
    }
    send({ op, id, boot: device.boot, position: device.position });
  });

  return {
    addresses: { controller: controller.port, devices: Object.fromEntries(fixture.devices.map(
      ([id, mode]) => [id, { port: active.get(id).channel.port, mode }])) },
    async close() {
      await controller.close();
      await Promise.all([...active.values()].map((item) => item.channel.close()));
    },
  };
}

if (process.argv[1] && pathToFileURL(process.argv[1]).href === import.meta.url) {
  const file = process.argv[2] ?? new URL('../fixtures/station.json', import.meta.url);
  const bench = await start(JSON.parse(await readFile(file, 'utf8')));
  process.stdout.write(JSON.stringify(bench.addresses) + '\n');
  const stop = () => bench.close();
  process.once('SIGINT', stop);
  process.once('SIGTERM', stop);
}

