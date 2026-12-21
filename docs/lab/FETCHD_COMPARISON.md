# memecoin-image-fetchd 与 IPFS 旁路实验

2026-12-20，静态对照主机 211 的 memecoin-image-fetchd 提交 c0deaf7 与 src 目录。未修改 fetchd，未进行两项目同样本性能对比。下文 fetchd 行号均指 src/fetchd.py。

## 重叠与分工

两者都以外部发币信号发现 CID，在用户访问前尝试将内容放到本地 Kubo。两者均非订阅全网新增 CID。fetchd 已经实现主动预热，可以作为业务入口。旁路实验可提供额外的原始块获取路径和对照评测。

| 环节 | fetchd | 当前旁路实验 |
|---|---|---|
| 信号与调度 | 1115–1149、1180–1450、1590 起。可选 Shrine、Flap 链上日志、PumpPortal、Chord、Four.meme 等，按 token 去重，支持失败接管、队列与重试 | 主机当前直接订阅 PumpDev，另可读取外部事件文件。按 token、图片根去重后安排同时 GET |
| 获取 | 814–894。Kubo pin/add 触发原生取块，同时请求上游和兜底 HTTP 网关 | probe/main.go、platform_race.py。独立 Bitswap 连接 Pinata 与候选 Peer，并发 DHT 与适用的 Flap 网关 |
| 写入 | raw 校验后 block/put。DAG-PB 尝试按原文件重算 CID 后 add，或校验 CAR 后 dag/import | abnode/cmd/sidecar/main.go。检查 CAR 根、哈希、可达性与缺块，后序 block/put，核对返回 CID 和长度 |
| 业务交付 | 603–748、940–1038、1477 起。覆盖 metadata 和图片、普通 HTTPS 与路径，SQLite 记录 token 关联，支持查询和 pin | gateway_ab.py 的本轮画像是先解析元数据，再只给 B 写图片，pin=false。对照 HTTP 完整 GET 与禁用网络取块的文件复读 |
| 指标 | 932–938、1051–1060。ready_ms 从收到信号到成功处理结束 | 从事件和 HTTP GET 两个时刻分别计时，超时保留在分母。接口回执、pin 和离线完整重读需要分开统计 |

## 最可能带来增量的部分

1. 在 warm_cid 并行加入 Go 定向取块路径，保留原有 HTTP、Kubo 拉取和最终 pin。不要对同一 token 启动两套完整业务流程。当前 Go sidecar 仅接收已组装的 CAR，仍需接入探针和任务调度，不能直接传入 CID 即获取内容。
2. verify_car（339–370）检查各块哈希及目标块存在，跳过 CAR 头，未遍历全部子链接。后续 pin 可能补齐内容。不能把这一阶段记录为已完整落地。对 DAG-PB 比较逐块在线写入与现有两条导入路径。先前实验针对在途 GET，不能据此断定 pin/add 的完成耗时。
3. 同步记录首个可信文件、Kubo 可离线完整读取、pin 完成三项时间。207、230、373 附近的 FetchResult.ms 存在毫秒时间戳减秒时间戳的问题。未见该字段进入 ready_ms 计算。
4. 先随机轮换两个隔离节点的角色，向两边送入同一批、同一时刻的真实候选，基线为原版 fetchd，实验组仅增加定向取块。按 raw、单块 DAG-PB、多块 DAG-PB 分组，报告 500 ms、1/3/10 秒完整命中率、独立挽回、额外流量与 pin 占用。独立评测 PumpDev 的发现时间差，避免与取块收益混淆。

相关实验见 [项目总报告](REPORT.md) 和 [主机首轮对照](host211-check/comparison.html)。主机首轮 21 张图中 13 张普通节点超时且 B 经 Pinata 成功，基线是普通 Kubo，不能当作相对 fetchd 的收益。
