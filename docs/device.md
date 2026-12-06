# 设备通讯与现场资料

各替身端口只监听本机。启动输出的 mode 分别采用 line（UTF-8 JSON 行）、binary（大端两字节长度和 UTF-8 JSON）和 udp（单报文 UTF-8 JSON）。TCP 连接的分块不等于消息边界，单条有效负载最长 16384 字节。UDP 首次接收设备推送之前发 op=listen。其他端可发 hello。每条请求带 id，设备回报 received 只确认接收，实际观测独立推送。history 可带 boot、after，读取设备当前代次保留的记录和最近收件确认，并报告是否有 gap。不同设备的启动周期与数据位置分别解释。

控制端用 JSON 行。advance 的 to 将模拟时钟前推并送出已有来件。inject 带 id（设备名）、kind 和 body，可发送新的原始观测。isolate、connect、restart、drop-reply 指定一个 id，分别用于模拟断接、重新接触、单设备启动以及丢失下条接收确认。requests 显示各设备真实收到的请求。台架不替运营人员决定物理结果。不同业务设备的 payload 见下列字段说明。

serial 给 gateway、wireId、bytes、localTick、direction、boot；wiring 给 panel、plug、device、connected、at；hello 给 device、features、generation；trial 给 request、device、actualChapter、effect。bytes 为十六进制，本场演练老端 7E..7F 包带校验和，新端以 02 开始、长度及包尾 03。短路回显方向与回信分开，在线 read 按本端实际回读。 旧例 7e100203157f 中正文 10 02 03 的低位和为 15。回信要验总和并考虑采样边界。新版 0202055503 中 02 为帧头，下一字节 02 是载荷长度。复用一路线路仍会受到真实发射间隔限制。 台架串口正文无业务请求 ID，外层请求 ID 只对应已接收的代理命令。maxQuietAfterWriteTicks 为旧路等待回返上界，超过仍须结合实际位置反馈。
