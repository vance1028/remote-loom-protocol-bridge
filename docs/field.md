# 现场设备接入与调配程序（field console）

本目录在台架 `tools/bench.mjs`（合成串口服务器 + 实体接线板 + 值班中心来件）之上，
提供零第三方依赖的本地 Node.js 现场程序 `tools/field.mjs` 与核心库 `src/`。
它只使用 `fixtures/station.json` 公布的两种合成织机协议帧，不按设备型号替设备回答。

## 拓扑（与台架四个端口一一对应）

| 台架设备 id | 通道模式 | 现场角色 | 关键来件 |
| --- | --- | --- | --- |
| `old-serial` | TCP 行 JSON | 旧织造试验机（老协议 `7E..7F`，校验和） | `serial`：回显 `direction=echo` 与间隔外真回信 `direction=receive` |
| `new-serial` | TCP 2 字节长度前缀 JSON | 新织造试验机（新版 `02 <len>..03`） | `serial` 轮询回执、`hello`（device/features/generation） |
| `cabling` | UDP JSON（先 `op=listen`） | 实体接线板 `p0` + 唯一只读独立监视通路（屏幕/位置读数） | `wiring` 接线事实、`local-read` 位置反馈 |
| `operator` | TCP 长度前缀 JSON | 值班中心：两组师傅已约实操与办结记录 | `trial`：request/device/actualChapter/effect |

程序通过真实 loopback 套接字联机；可在进程内启动台架（测试/`demo`）、
以子进程启动 `npm run bench`（`--spawn-bench`），或连接操作员已启动的台架
（`--addresses-file <地址JSON行文件>`）。

## 一键演练

```bash
npm run demo            # 等价 node tools/field.mjs demo（中文检查清单 + data/field-report.json）
npm run drill           # node tools/drill.mjs，同样的 20 项检查；彩排台账用独立的
                        # data/drill-ledger.json，每次开场重置，可重复运行
npm test                # 13 个 node:test 用例（含全部安全规则的注入式验证）
```

`demo`/`drill` 会像验收测试一样，通过台架控制端 `inject` 送出剧本之外的“现场来件”
（回显、真回信、独立位置反馈、歧义双回信、复位、重连），驱动引擎走完所有规则；
**决策引擎本身从不注入或编造设备回信**。20 项检查全部通过时进程退出码为 0，
报告在 `data/field-report.json`，彩排台账在 `data/drill-ledger.json`（均被 gitignore）。
操作员日常台账默认是 `./data/field-ledger.json`（由各子命令 `--ledger` 指定），
其中未结清的不确定占用会跨进程保留，不会被下次运行自动清除。

## 操作员命令

```bash
# 1) 录入一台新到机台（只记录声称信息；能力以后续联机证据为准）
node tools/field.mjs add-machine --name "新到新版织机" --protocol modern \
  --channel new-serial --candidate-address 37 --ledger data/field-ledger.json --json

# 2) 实地发现：推进剧本、联四个通道，辨认接线/报文结构/身份/可下发命令集合
node tools/field.mjs discover --json
node tools/field.mjs routes

# 3) 读设备（旧机实际张紧回报 / 新机轮询回执）
node tools/field.mjs read old
node tools/field.mjs read n2 --json

# 4) 下发真实操作帧（帧也可由预置构造；帧必须过结构/校验）
node tools/field.mjs send old --preset legacy-weave-write --kind write --wait-ms 3000
node tools/field.mjs send n2  --frame 020306013303 --kind write

# 5) 按两组师傅的已约清单执行下一笔实操
node tools/field.mjs practice old --policy preserve-booked
node tools/field.mjs practice new --policy box-to-n2

# 6) 同一次试用请求 T7 的两条命令是否共用硬件通路 + 唯一透传盒分配
node tools/field.mjs plan T7

# 7) 断网重连后的核对（history 重读、跨端分配/晚响应、不确定占用）
node tools/field.mjs reconcile
node tools/field.mjs status --json
node tools/field.mjs report --json

# 8) 实时监视 / 交互式终端
node tools/field.mjs watch
node tools/field.mjs repl
```

通用选项：`--ledger <path>`（默认仓库内 `data/field-ledger.json`，与运行 cwd 无关）、
`--fixture <path>`、`--json`（失败时输出 `{ok:false,error:{code,message}}` 信封并以
退出码 1 结束）、`--addresses-file <path>`、`--spawn-bench`、`--no-advance`。
目标名支持别名：`old`/`old-serial` 指向旧机线路，`n2`/`new`/`new-serial` 都指向
hello 正名后的新机线路。连接外部台架时，先 `npm run bench > addresses.txt`，
再传 `--addresses-file addresses.txt`。

## 协议实现（`src/protocol.mjs`）

- 旧帧：`7E <正文> <校验和> 7F`，校验和 = 正文无符号字节和低 8 位。
  向量：`7e100203157f`（正文 `10 02 03`，和 `0x15`）；真回信 `7e100402167f`（校验 `0x16`）。
- 新帧：`02 <N> <N 字节载荷> 03`，如 `0202055503`（载荷 `05 55`）。
- `FrameStreamDecoder` 处理 TCP 半包/粘连/噪声与重同步（“考虑采样边界”）；
  坏校验、长度不符、缺帧尾一律 `ok:false`，绝不作为回信关联。
- 主动下发的新帧均不与剧本重复：旧织造写 `7e100701187f`（正文 `10 07 01`）、
  新写 `020306013303`（载荷 `06 01 33`）等。

## 现场安全规则如何落地

1. **回显不是回信。** `direction=echo` 或与本端刚发出帧字节完全一致的来件只标记
   `echoed`；旧路 `receive` 还要求 `localTick >= serial.legacyReplyMin(26)`、
   超出 `echoMaxTick(20)` 窗口并校验和通过，才成为 `genuine-reply`。
2. **外层 id 只是代理接收。** 台架 JSON 外层请求 id 的 `received`/`hello` 响应
   只证明代理收到；只有“合法候选回信 + 独立位置反馈一致”才把写请求置为 `confirmed`。
3. **旧串口正文没有业务请求号**（`unknownWrite.carriesLegacyCommandId=false`）。
   回信按合成协议命令族结构打分（`10 02 03→10 04`、`10 07→10 08`、
   新 `op05→op05`、`op06→op07`）后保守关联；写回信永远只是 `candidateReplies`，
   必须再得到位置/`pos-confirmed` 佐证。一次位置佐证最多结清最老一条写；
   同一写挂两个无编号候选、被标 `ambiguous`、或线上有其他未决写时，**实时路径与
   `reconcileLateWrites()` 都不会自动确认**（歧义闸门在 `#evaluateConfirmation`
   与显式结清两处同时生效），只会保持待核对/不确定占用。
   另外，只要来件字节与本端在该通道发出的帧逐字节相同，即使 `direction` 被标成
   `receive` 也一律按回显处理（字节一致性优先于方向字段）。
4. **写超时的不确定占用。** 写后在等待上界内未闭环：请求转 `timeout-uncertain`，
   在台账 `occupancy[lineKey]` 保持线路占用；同线新写抛 `LineOccupiedError` 被拦截，
   但**读取照常允许**（读可独立查实，并有接线板独立 monitor 通路交叉核对）。
   随后经 cabling 通路发 `monitor-read` 并等待 `local-read` 位置反馈，检查结果入账；
   占用在晚响应与位置唯一闭环前不自动解除（`reconcileLateWrites()` 显式结清歧义已消除者）。
5. **重连缓存不自动认现行接线。** 新会话/通道关闭即把台账路由降为 `cached-stale`；
   `discover()` 在没有本轮活证据时只报缓存；`reconcile()` 在活连接上重读设备当前代次
   保留的 history（按位置幂等去重），重新收到 wiring/serial/hello 后才恢复 `verified`。
   台账为原子落盘 JSON，断网期间已获得的机台身份、回信、归属与办结记录不丢；
   两台可分别 `isolate/connect`、`reconnectChannel()`。
6. **复位占用不跨台扇请求。** 试用复位只在 `pathOccupancy` 登记复位设备自己的
   `lineKey`（`scope:'line'`）；下发按已核验路由点对点投递，守卫只拦截同线新写。
   测试断言复位期间其他台子的台架请求数不增加、目标请求在台架 `requests` 中恰好一次。
7. **唯一透传盒与同硬件组。** 两条命令的硬件组键为
   `adapter-<adapter.one>:<gateway>@<panel>`（本场两者都是 `adapter-1:G@p0`，
   且 `load.sharedEmitter=1`），即同一组硬件通路、共享一个带回信验证的外置透传盒。
   `planTrial('T7')` 同时给出 `box-to-old` 与 `box-to-n2` 两套后果：
   - 默认 `preserve-booked → box-to-old`：原组老协议已有合法张紧回报与
     `T7 old/ch1/pos-confirmed` 证据链，可完成原组 `monitor+weave`；
     新组 `write` 在当前 hello（仅 `monitor,read`）下必须等能力重新核验，
     其 `read/monitor` 查看仍按报告成立。
   - `box-to-n2`：可更快做一轮带实际答复的新版端到端探测（演练第 4 轮用实际闭环
     重新核验了 n2 的 write），但原台 weave 回信验证保险段降级为本机只读监视并延期。
8. **跨端重新分配与晚响应展示。** `trial` 来件按 `request` 聚合成章节时间线
   （T7：`n2/ch0/pending@17` → `old/ch1/pos-confirmed@32`）；展示键变化写入
   `ledger.reconciliation` 并发出 `display-change`；重连核对输出 `reassigned` 与
   `latestDisplay`，识别晚响应是否改变先前展示。

## 代码结构

```
src/protocol.mjs      两种帧的编解码、校验、流式分帧、语义标注、预置命令
src/bench-client.mjs  JsonChannel(TCP line/binary、UDP)、ControllerClient、BenchHandle
                      （startInProcess / spawn / fromAddresses）
src/ledger.mjs        原子持久化台账：机台/身份/接线/路由/来件/请求/回信/作业/
                      调配/占用/核对/审计，全部稳定键幂等
src/engine.mjs        FieldStation：发现、分类关联、写状态机、位置反馈、
                      通路调配、实操调度、重连核对
src/drill.mjs         20 项检查的端到端演练剧本（场景侧 inject 来件）
tools/field.mjs       操作员 CLI（子命令 + REPL）
tools/drill.mjs       drill 入口
test/field.test.mjs   引擎/规则注入式测试（8 个）
test/cli.test.mjs     CLI 子进程测试（3 个）
test/bench.test.mjs   台架自身测试（仓库原有，2 个）
```

## 验收映射

`test/field.test.mjs` 与 `src/drill.mjs` 的检查逐条对应任务说明中的硬规则：
协议向量与采样边界、回显/真回信区分（含误标 receive 的字节级回显）、T7 跨端分配、
成功闭环、超时不确定占用、歧义双回信在实时/延迟两条路径都不得双成功、
重连缓存失效与 history 恢复（display-change 重放幂等）、新机写能力重新核验、
复位不扇出、台账持久化、目标别名、JSON 错误信封、CLI 与一键演练。
运行 `npm test` 应得到 `18 pass / 0 fail`（台架原有 2 + 引擎规则 11 + CLI 5）。
