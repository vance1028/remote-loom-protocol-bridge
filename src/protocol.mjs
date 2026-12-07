// 合成织机协议编解码（本场演练只使用 fixtures/station.json 公布的两种帧）。
//
// 旧端（legacy）：7E <正文...> <校验和> 7F
//   校验和 = 正文所有无符号字节之和取低 8 位（docs/device.md 旧例 7e100203157f：
//   正文 10 02 03 的低位和为 0x15）。
// 新端（modern）：02 <载荷长度 N> <N 字节载荷> 03
//   例 0202055503：帧头 02，长度字节 02，载荷 05 55，包尾 03。
//
// 本模块同时提供流式分帧器，处理 TCP 分块不等于消息边界、半包、粘连与采样边界。

export const LEGACY_START = 0x7e;
export const LEGACY_END = 0x7f;
export const MODERN_START = 0x02;
export const MODERN_END = 0x03;

export class ProtocolError extends Error {
  constructor(message, { code = 'protocol-error', frame } = {}) {
    super(message);
    this.name = 'ProtocolError';
    this.code = code;
    if (frame !== undefined) this.frame = frame;
  }
}

export function toHex(bytes) {
  return Buffer.from(bytes).toString('hex').toLowerCase();
}

export function fromHex(hex) {
  if (typeof hex !== 'string') throw new ProtocolError('十六进制报文必须是字符串', { code: 'bad-hex' });
  const clean = hex.trim().replace(/^0x/i, '').replace(/[\s:-]/g, '');
  if (clean.length === 0 || clean.length % 2 !== 0 || !/^[0-9a-fA-F]*$/.test(clean)) {
    throw new ProtocolError(`非法十六进制报文: ${hex}`, { code: 'bad-hex' });
  }
  return Buffer.from(clean, 'hex');
}

/** 旧协议正文校验和：无符号字节和的低 8 位。 */
export function legacyChecksum(body) {
  const buf = Buffer.from(body);
  let sum = 0;
  for (const b of buf) sum = (sum + b) & 0xff;
  return sum;
}

/** 构造旧协议完整帧（不含任何业务请求 ID——旧台串口正文本来就没有）。 */
export function encodeLegacy(body, { maxFrameLength = 64 } = {}) {
  const payload = Buffer.from(body);
  const frame = Buffer.concat([
    Buffer.from([LEGACY_START]),
    payload,
    Buffer.from([legacyChecksum(payload), LEGACY_END]),
  ]);
  if (frame.length > maxFrameLength) {
    throw new ProtocolError(`旧协议帧长 ${frame.length} 超过上限 ${maxFrameLength}`, { code: 'frame-too-long', frame });
  }
  return frame;
}

/** 构造新协议完整帧：02 <len> <payload> 03。 */
export function encodeModern(payload, { maxFrameLength = 64 } = {}) {
  const body = Buffer.from(payload);
  if (body.length > 255) throw new ProtocolError('新协议载荷长度超过单字节上限 255', { code: 'payload-too-long' });
  const frame = Buffer.concat([
    Buffer.from([MODERN_START, body.length]),
    body,
    Buffer.from([MODERN_END]),
  ]);
  if (frame.length > maxFrameLength) {
    throw new ProtocolError(`新协议帧长 ${frame.length} 超过上限 ${maxFrameLength}`, { code: 'frame-too-long', frame });
  }
  return frame;
}

export function detectProtocol(frame) {
  const buf = Buffer.isBuffer(frame) ? frame : fromHex(frame);
  if (!buf.length) return 'unknown';
  if (buf[0] === LEGACY_START) return 'legacy';
  if (buf[0] === MODERN_START) return 'modern';
  return 'unknown';
}

/**
 * 解析一帧旧协议报文。返回结构化结果；校验失败时 ok=false 并给出原因，
 * 调用方据此决定是否丢弃/重同步，绝不能把坏帧当成设备回信。
 */
export function parseLegacy(frame, { maxFrameLength = 64 } = {}) {
  const raw = Buffer.isBuffer(frame) ? frame : fromHex(frame);
  const hex = toHex(raw);
  const fail = (reason, code = 'bad-legacy-frame') => ({ ok: false, protocol: 'legacy', hex, reason, code });
  if (raw.length < 4) return fail(`旧帧过短（${raw.length} 字节）`);
  if (raw[0] !== LEGACY_START) return fail('缺少 7E 帧头', 'bad-start');
  if (raw[raw.length - 1] !== LEGACY_END) return fail('缺少 7F 帧尾', 'bad-end');
  if (raw.length > maxFrameLength) return fail(`帧长 ${raw.length} 超过 ${maxFrameLength}`, 'frame-too-long');
  const body = raw.subarray(1, raw.length - 2);
  const checksumByte = raw[raw.length - 2];
  const expected = legacyChecksum(body);
  const checksumValid = checksumByte === expected;
  return {
    ok: checksumValid,
    protocol: 'legacy',
    hex,
    start: LEGACY_START,
    end: LEGACY_END,
    body: Buffer.from(body),
    bodyHex: toHex(body),
    checksum: checksumByte,
    expectedChecksum: expected,
    checksumValid,
    reason: checksumValid ? null : `校验和不符：帧内 0x${checksumByte.toString(16).padStart(2, '0')}，计算 0x${expected.toString(16).padStart(2, '0')}`,
    command: body.length ? body[0] : null,
  };
}

/** 解析一帧新协议报文。 */
export function parseModern(frame, { maxFrameLength = 64 } = {}) {
  const raw = Buffer.isBuffer(frame) ? frame : fromHex(frame);
  const hex = toHex(raw);
  const fail = (reason, code = 'bad-modern-frame') => ({ ok: false, protocol: 'modern', hex, reason, code });
  if (raw.length < 4) return fail(`新帧过短（${raw.length} 字节）`);
  if (raw[0] !== MODERN_START) return fail('缺少 02 帧头', 'bad-start');
  const length = raw[1];
  const expectedLength = 3 + length;
  if (raw.length !== expectedLength) {
    return fail(`长度字节声明载荷 ${length}，实际整帧 ${raw.length}，应为 ${expectedLength}`, 'length-mismatch');
  }
  if (raw[raw.length - 1] !== MODERN_END) return fail('缺少 03 包尾', 'bad-end');
  if (raw.length > maxFrameLength) return fail(`帧长 ${raw.length} 超过 ${maxFrameLength}`, 'frame-too-long');
  const payload = raw.subarray(2, raw.length - 1);
  return {
    ok: true,
    protocol: 'modern',
    hex,
    start: MODERN_START,
    end: MODERN_END,
    length,
    payload: Buffer.from(payload),
    payloadHex: toHex(payload),
    op: payload.length ? payload[0] : null,
  };
}

/** 按首字节自动选择解析器；无法识别时返回 ok=false。 */
export function parseFrame(frame, options = {}) {
  const protocol = detectProtocol(frame);
  if (protocol === 'legacy') return parseLegacy(frame, options);
  if (protocol === 'modern') return parseModern(frame, options);
  return { ok: false, protocol: 'unknown', hex: Buffer.isBuffer(frame) ? toHex(frame) : String(frame), reason: '无法识别的帧头（既非 7E 也非 02）', code: 'unknown-start' };
}

/**
 * 流式分帧器：喂入任意网络块，吐出完整帧与错误。
 * 对旧协议在坏校验时逐字节重同步；对新协议按长度字节切帧并在失配时重同步。
 */
export class FrameStreamDecoder {
  constructor({ maxFrameLength = 64 } = {}) {
    this.maxFrameLength = maxFrameLength;
    this.pending = Buffer.alloc(0);
    this.frames = [];
    this.errors = [];
  }

  push(chunk) {
    this.pending = Buffer.concat([this.pending, Buffer.from(chunk)]);
    this.frames = [];
    this.errors = [];
    // 防止对端异常时缓冲无限增长
    if (this.pending.length > this.maxFrameLength * 8 + 64) {
      this.errors.push({ code: 'buffer-overflow', reason: '采样缓冲超过重同步上限，清空' });
      this.pending = Buffer.alloc(0);
      return { frames: this.frames, errors: this.errors };
    }
    let guard = 0;
    while (this.pending.length && guard++ < 1024) {
      const first = this.pending[0];
      if (first === LEGACY_START) {
        const end = this.pending.indexOf(LEGACY_END, 1);
        if (end === -1) break; // 包尾未到，等待后续采样
        const candidate = this.pending.subarray(0, end + 1);
        this.pending = this.pending.subarray(end + 1);
        const parsed = parseLegacy(candidate, { maxFrameLength: this.maxFrameLength });
        if (parsed.ok) this.frames.push(parsed);
        else this.errors.push({ hex: parsed.hex, code: parsed.code, reason: parsed.reason });
        continue;
      }
      if (first === MODERN_START) {
        if (this.pending.length < 2) break;
        const length = this.pending[1];
        const total = 3 + length;
        if (length > this.maxFrameLength - 3) {
          this.errors.push({ code: 'length-too-large', reason: `新协议长度字节 ${length} 超上限` });
          this.pending = this.pending.subarray(1); // 重同步
          continue;
        }
        if (this.pending.length < total) break; // 整帧未到
        const candidate = this.pending.subarray(0, total);
        this.pending = this.pending.subarray(total);
        const parsed = parseModern(candidate, { maxFrameLength: this.maxFrameLength });
        if (parsed.ok) this.frames.push(parsed);
        else this.errors.push({ hex: parsed.hex, code: parsed.code, reason: parsed.reason });
        continue;
      }
      // 噪声/采样边界外字节：丢弃一个字节继续找帧头
      this.pending = this.pending.subarray(1);
    }
    return { frames: this.frames, errors: this.errors };
  }
}

/**
 * 合成织机报文的轻量语义标注。只依据 fixtures 中出现过的结构命名，
 * 不按设备型号臆造含义；无法确定时返回 generic。
 */
export function describeFrame(parsed) {
  if (!parsed || !parsed.ok) return { kind: 'invalid', label: '无效报文' };
  if (parsed.protocol === 'legacy') {
    const b = parsed.body;
    const key = parsed.bodyHex;
    const known = {
      '100203': { kind: 'legacy-tension-poll', label: '旧机张紧查询（正文 10 02 03）' },
      '100402': { kind: 'legacy-tension-report', label: '旧机实际张紧回报（正文 10 04 02）', tensionCode: b.length >= 3 ? b[2] : null },
    };
    if (known[key]) return { ...known[key], command: parsed.command };
    if (b[0] === 0x10) {
      return { kind: 'legacy-loom-10', label: `旧机织造命令族 0x10（正文 ${parsed.bodyHex}）`, command: 0x10, data: b.subarray(1).toString('hex') };
    }
    return { kind: 'legacy-generic', label: `旧协议报文（正文 ${parsed.bodyHex}）` };
  }
  const p = parsed.payload;
  if (p[0] === 0x05 && p.length >= 2) {
    return { kind: 'modern-poll-receipt', label: `新机轮询实际回执（op=05 code=0x${p[1].toString(16)}）`, op: 0x05, receiptCode: p[1] };
  }
  if (p[0] === 0x05) return { kind: 'modern-poll', label: '新机轮询请求（op=05）', op: 0x05 };
  if (p[0] === 0x06) return { kind: 'modern-write', label: `新机写命令（op=06，载荷 ${parsed.payloadHex}）`, op: 0x06 };
  return { kind: 'modern-generic', label: `新协议报文（载荷 ${parsed.payloadHex}）`, op: parsed.op };
}

/** 构造本场演练使用的、fixture 中未出现过的真实操作帧（供程序主动下发）。 */
export const commands = {
  /** 旧机张紧/位置读取：沿用公布的查询正文 10 02 03。 */
  legacyTensionRead() {
    return encodeLegacy([0x10, 0x02, 0x03]);
  },
  /** 旧机织造写（下一笔实操）：新正文 10 07 <chapter>，不会与剧本帧重复。 */
  legacyWeaveWrite(chapter = 1) {
    return encodeLegacy([0x10, 0x07, chapter & 0xff]);
  },
  /** 新机轮询读取：载荷 op=05。 */
  modernPollRead() {
    return encodeModern([0x05]);
  },
  /** 新机写命令：载荷 06 <chapter> <value>（是否可下发以实际能力核验为准）。 */
  modernWrite(chapter = 1, value = 0x33) {
    return encodeModern([0x06, chapter & 0xff, value & 0xff]);
  },
};
