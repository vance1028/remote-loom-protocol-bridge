// 现场调配程序的库入口（CLI 见 tools/field.mjs）。
// 典型用法：
//   import { start } from './tools/bench.mjs';
//   import { FieldStation, Ledger, BenchHandle } from './src/index.mjs';
//   const bench = await start(fixture);
//   const station = new FieldStation({ fixture, ledger: new Ledger(path), addresses: bench.addresses });
//   await station.connect();
//   await station.advanceTimeline();
//   const plan = station.planTrial('T7');
//   ...
export { FieldStation, LineOccupiedError, AdapterBusyError, hardwareGroupOf } from './engine.mjs';
export { Ledger, freshLedger, LEDGER_SCHEMA } from './ledger.mjs';
export { BenchHandle, JsonChannel, ControllerClient, nextOuterId, readAddressesFile } from './bench-client.mjs';
export {
  encodeLegacy, encodeModern, parseFrame, parseLegacy, parseModern, detectProtocol,
  legacyChecksum, fromHex, toHex, FrameStreamDecoder, describeFrame, commands,
  ProtocolError,
} from './protocol.mjs';
export { runDrill } from './drill.mjs';
