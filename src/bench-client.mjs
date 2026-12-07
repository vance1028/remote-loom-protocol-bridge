// 与合成串口服务器（tools/bench.mjs）和实体接线板（cabling UDP）联机的客户端层。
// 只使用 Node 内置模块；复用台架导出的 frame/consume，保证分帧语义与台架一致。
import { EventEmitter } from 'node:events';
import { createConnection } from 'node:net';
import { createSocket } from 'node:dgram';
import { once } from 'node:events';
import { spawn } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { dirname, resolve } from 'node:path';
import { frame as benchFrame, consume as benchConsume, start as startBench } from '../tools/bench.mjs';

const HOST = '127.0.0.1';
const REPO_ROOT = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const BENCH_SCRIPT = resolve(REPO_ROOT, 'tools', 'bench.mjs');

let idCounter = 0;
export function nextOuterId(prefix = 'op') {
  idCounter += 1;
  return `${prefix}-${Date.now().toString(36)}-${idCounter}-${Math.random().toString(36).slice(2, 7)}`;
}

function withTimeout(promise, ms, label) {
  if (!ms) return promise;
  let timer;
  const timeout = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`${label || '调用'}超时（${ms}ms）`)), ms);
  });
  return Promise.race([promise, timeout]).finally(() => clearTimeout(timer));
}

/**
 * 台架设备通道：TCP（line/binary）或 UDP。
 * - call() 按报文 id 关联响应（台架对 hello/history/已接收命令都回带同一 id）；
 * - 无 id 的推送（at/device/position/kind/body）通过 'message' 事件抛出；
 * - 连接关闭抛出 'close'，上层据此把该线路证据标记为待重新核验。
 */
export class JsonChannel extends EventEmitter {
  constructor({ name, port, mode, host = HOST, callTimeoutMs = 4000 }) {
    super();
    this.name = name;
    this.port = port;
    this.mode = mode; // line | binary | udp
    this.host = host;
    this.callTimeoutMs = callTimeoutMs;
    this.pending = new Map();
    this.connected = false;
    this.closed = false;
    this.socket = null;
    this._parser = null;
  }

  async connect() {
    if (this.mode === 'udp') return this.#connectUdp();
    return this.#connectTcp();
  }

  #dispatch(message) {
    if (message && typeof message.id === 'string' && this.pending.has(message.id)) {
      const { resolve, reject, timer } = this.pending.get(message.id);
      clearTimeout(timer);
      this.pending.delete(message.id);
      resolve(message);
      return;
    }
    this.emit('message', message);
  }

  async #connectTcp() {
    const socket = createConnection({ port: this.port, host: this.host });
    this.socket = socket;
    this._parser = benchConsume(this.mode, (message) => this.#dispatch(message));
    socket.on('data', (block) => {
      try { this._parser(block); } catch (err) { this.emit('protocol-error', err); }
    });
    socket.on('error', (err) => this.emit('error', err));
    socket.on('close', () => {
      const wasConnected = this.connected;
      this.connected = false;
      for (const [id, entry] of this.pending) {
        clearTimeout(entry.timer);
        entry.reject(new Error(`通道 ${this.name} 已关闭`));
        this.pending.delete(id);
      }
      if (wasConnected) this.emit('close');
    });
    await new Promise((resolveConnect, rejectConnect) => {
      socket.once('connect', resolveConnect);
      socket.once('error', rejectConnect);
    });
    this.connected = true;
    return this;
  }

  async #connectUdp() {
    const socket = createSocket('udp4');
    this.socket = socket;
    socket.on('message', (buffer) => {
      try { this.#dispatch(JSON.parse(buffer.toString('utf8'))); }
      catch (err) { this.emit('protocol-error', err); }
    });
    socket.on('error', (err) => this.emit('error', err));
    await new Promise((resolveConnect, rejectConnect) => {
      socket.bind(0, this.host, () => resolveConnect());
      socket.once('error', rejectConnect);
    });
    this.connected = true;
    return this;
  }

  write(message) {
    const payload = benchFrame(message, this.mode);
    if (this.mode === 'udp') this.socket.send(payload, this.port, this.host);
    else this.socket.write(payload);
  }

  /** 发送并等待同 id 响应；超时或断连拒绝。 */
  call(message, { timeoutMs = this.callTimeoutMs } = {}) {
    const id = message.id || nextOuterId(`${this.name}-call`);
    const outbound = { ...message, id };
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        if (this.pending.has(id)) {
          this.pending.delete(id);
          reject(new Error(`通道 ${this.name} 等待 id=${id} 响应超时`));
        }
      }, timeoutMs);
      this.pending.set(id, { resolve, reject, timer });
      try {
        this.write(outbound);
      } catch (err) {
        clearTimeout(timer);
        this.pending.delete(id);
        reject(err);
      }
    });
  }

  /** 重新建立 TCP 连接（UDP 无连接，直接复用）。 */
  async reconnect() {
    this.close();
    this.closed = false;
    await this.connect();
    return this;
  }

  close() {
    this.closed = true;
    for (const [id, entry] of this.pending) {
      clearTimeout(entry.timer);
      entry.reject(new Error(`通道 ${this.name} 正在关闭`));
      this.pending.delete(id);
    }
    try {
      if (this.mode === 'udp') this.socket?.close();
      else this.socket?.destroy();
    } catch { /* 关闭幂等 */ }
    this.connected = false;
  }
}

/**
 * 台架控制端（JSON 行）。控制端回复不带我们的调用 id（inject 的 id 是设备名），
 * 且严格按请求顺序回复，因此用 FIFO 配对。
 */
export class ControllerClient extends EventEmitter {
  constructor({ port, host = HOST, callTimeoutMs = 4000 }) {
    super();
    this.port = port;
    this.host = host;
    this.callTimeoutMs = callTimeoutMs;
    this.socket = null;
    this.queue = [];
    this.waiters = [];
    this.connected = false;
  }

  async connect() {
    const socket = createConnection({ port: this.port, host: this.host });
    this.socket = socket;
    const parser = benchConsume('line', (message) => this.#onMessage(message));
    socket.on('data', (block) => { try { parser(block); } catch (err) { this.emit('protocol-error', err); } });
    socket.on('error', (err) => this.emit('error', err));
    socket.on('close', () => { this.connected = false; this.emit('close'); });
    await once(socket, 'connect');
    this.connected = true;
    return this;
  }

  #onMessage(message) {
    const waiter = this.waiters.shift();
    if (waiter) {
      clearTimeout(waiter.timer);
      waiter.resolve(message);
    } else {
      this.queue.push(message);
      this.emit('message', message);
    }
  }

  request(message, { timeoutMs = this.callTimeoutMs } = {}) {
    return withTimeout(new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        const idx = this.waiters.findIndex((w) => w.timer === timer);
        if (idx >= 0) this.waiters.splice(idx, 1);
        reject(new Error(`控制端命令 ${message.op} 超时`));
      }, timeoutMs);
      this.waiters.push({ resolve, reject, timer });
      this.socket.write(benchFrame(message, 'line'));
    }), timeoutMs + 50, `控制端 ${message.op}`);
  }

  async advanceTo(to) {
    return this.request({ op: 'advance', to: Number(to) });
  }

  async inject(id, kind, body) {
    return this.request({ op: 'inject', id, kind, body });
  }

  async requests() {
    return this.request({ op: 'requests' });
  }

  async deviceAction(op, id) {
    return this.request({ op, id });
  }

  close() {
    try { this.socket?.destroy(); } catch { /* 幂等 */ }
    this.connected = false;
  }
}

/**
 * 台架句柄：三种联机方式
 *  - startInProcess(fixture)：测试/演练直接复用台架 start（仍是真实 loopback 端口）；
 *  - spawn(fixturePath)：以子进程启动 `node tools/bench.mjs`，读取首行地址；
 *  - fromAddresses(addresses)：连接操作员已启动的台架（npm run bench）。
 */
export class BenchHandle {
  constructor({ addresses, bench = null, child = null, ownsBench = false, ownsProcess = false } = {}) {
    this.addresses = addresses;
    this.bench = bench;
    this.child = child;
    this.ownsBench = ownsBench;
    this.ownsProcess = ownsProcess;
  }

  static async startInProcess(fixture) {
    const bench = await startBench(fixture);
    return new BenchHandle({ addresses: bench.addresses, bench, ownsBench: true });
  }

  static async spawn(fixturePath = resolve(REPO_ROOT, 'fixtures', 'station.json')) {
    const child = spawn(process.execPath, [BENCH_SCRIPT, fixturePath], {
      cwd: REPO_ROOT,
      stdio: ['ignore', 'pipe', 'pipe'],
      env: process.env,
    });
    let stdout = '';
    const addresses = await new Promise((resolveAddresses, reject) => {
      const timer = setTimeout(() => reject(new Error('等待台架地址输出超时')), 8000);
      child.stdout.on('data', (chunk) => {
        stdout += chunk.toString('utf8');
        const line = stdout.split(/\r?\n/).find((l) => l.trim().startsWith('{') && l.includes('controller'));
        if (line) {
          clearTimeout(timer);
          try { resolveAddresses(JSON.parse(line)); } catch (err) { reject(err); }
        }
      });
      child.on('error', (err) => { clearTimeout(timer); reject(err); });
      child.on('exit', (code) => {
        clearTimeout(timer);
        reject(new Error(`台架进程提前退出 code=${code}`));
      });
    });
    child.stderr.on('data', () => { /* 台架静默即可；保留管道避免阻塞 */ });
    return new BenchHandle({ addresses, child, ownsProcess: true });
  }

  static fromAddresses(addresses) {
    return new BenchHandle({ addresses, ownsBench: false, ownsProcess: false });
  }

  /** 建立全部通道；返回 { controller, channels }。 */
  async connectClients({ callTimeoutMs = 4000 } = {}) {
    const controller = new ControllerClient({ port: this.addresses.controller, callTimeoutMs });
    await controller.connect();
    const channels = {};
    for (const [id, info] of Object.entries(this.addresses.devices)) {
      const channel = new JsonChannel({ name: id, port: info.port, mode: info.mode, callTimeoutMs });
      await channel.connect();
      channels[id] = channel;
    }
    return { controller, channels };
  }

  async close(clients) {
    try { clients?.controller?.close(); } catch { /* ignore */ }
    for (const channel of Object.values(clients?.channels || {})) {
      try { channel.close(); } catch { /* ignore */ }
    }
    if (this.ownsBench && this.bench) {
      await this.bench.close().catch(() => {});
    }
    if (this.ownsProcess && this.child) {
      this.child.kill('SIGTERM');
      await once(this.child, 'exit').catch(() => {});
    }
  }
}

/** 读取外部台架地址文件（`npm run bench` 首行 JSON 可重定向保存）。 */
export async function readAddressesFile(file) {
  const { readFile } = await import('node:fs/promises');
  const text = await readFile(resolve(file), 'utf8');
  const line = text.split(/\r?\n/).map((l) => l.trim()).find((l) => l.startsWith('{') && l.includes('controller'));
  if (!line) throw new Error(`地址文件 ${file} 中未找到台架地址 JSON`);
  return JSON.parse(line);
}
