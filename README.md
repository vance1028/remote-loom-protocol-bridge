# 多站织造控制台的设备能力发现与租用协议

本地台架供串口协议与实际流量隔离联调。现场参数、端口列表和合成来件在 `fixtures/station.json`。通信与控制见 [设备通讯](docs/device.md)，现场接入/调配程序的规则、命令与状态机见 [现场程序说明](docs/field.md)。

使用 Node.js 22.14.0，项目没有第三方依赖。`npm test` 运行台架与现场程序的全部测试（18 个用例）。`npm run bench` 启动合成台架并输出地址，用 Ctrl+C 结束；现场控制端可注入新来件。

## 现场设备接入与调配程序

```bash
npm run demo          # 一键端到端演练：联机台架+接线板，20 项现场规则检查，
                      # 写出 data/field-report.json 与可重复的 data/drill-ledger.json
npm run drill         # 同上的演练入口（tools/drill.mjs）
npm run field -- --help   # 操作员 CLI：录入机台 / discover / read / send /
                          # practice / plan / reconcile / status / watch / repl
```

典型流程：

```bash
# 录入新到机台（声称信息，不据此替设备回答）
node tools/field.mjs add-machine --name "新到新版织机" --protocol modern \
  --channel new-serial --candidate-address 37

# 实地发现哪条线路真的能办（辨认接线、报文结构、身份与可下发命令集合）
node tools/field.mjs discover --json

# 读取设备并按两组师傅的已约清单执行下一笔模拟实操
node tools/field.mjs read old
node tools/field.mjs practice old
node tools/field.mjs plan T7
```

也可以先 `npm run bench > addresses.txt` 启动独立台架，再用
`node tools/field.mjs discover --addresses-file addresses.txt` 联机；
或用 `--spawn-bench` 让现场程序自行拉起台架子进程。

程序对关键现场纪律的保证：旧机回显不计回信、无业务编号回信须结合位置反馈保守关联、
写超时保持线路不确定占用且不阻塞只读、两个可能回信不会被同时计为两个写成功、
重连后台账候选地址须经本轮证据重新辨认、唯一外置透传盒按同硬件通路分组调配、
试用复位只冻结本线而不向其他台子扇请求、断网作业持久化并在重连后核对晚响应与跨端改派。
