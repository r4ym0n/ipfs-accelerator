# R70 香港单机预热实验

服务只处理 PumpDev 公开 Solana 创建流中的无子路径 metadata CID。通过原 fetchd 队列、4 个 worker、预取、定向 Bitswap 与 Filebase 校验导入、pin、重试和本机 SQLite 记录结果。额外过滤普通 HTTP 图片与来源 URL。只开启当前基准对应的发射平台。每个进程独立生成临时节点身份，实验仓库沿用 R59 checknode，不能替代有固定身份和 GC 策略的生产节点。

在 VM 根目录执行 python3 research/rounds/r70/build_reader.py 同步用户与链上解码逻辑。执行 .venv/bin/python research/rounds/r70/smoke.py 可在独立临时目录启动一轮 90 秒对照，结束自动关停。结果目录下的 ab-*/events.jsonl 用 python3 research/rounds/r70/metrics.py 加对应 ab 目录复算。

香港单机使用专用目录 /opt/ipfs-preheat70，放置 service.py、compare.py、chain.py、reader.py、metrics.py、fetchd.py 和 bin 下已核验的 checknode、acceleratord。使用独立 venv，依赖 services/fetchd/requirements.txt。systemd 单元使用动态用户与独立状态目录。服务健康检查为本机 127.0.0.1 端口 18710 的 /health。健康状态只代表进程在线，同时检查 feed_mints、image_ok、meta_pin_ok、queue、重试与失败数。当前实际回环网关由状态目录下 ready.json 的 gateway 指定。不要公开管理端口。

在同一机器上使用独立实验用户或管理员运行 compare.py 状态目录 秒数。对照进程只在运行期间开启不预热的第二套节点。两端均用同版本按需直连，T0 为独立 Solana processed 消息。时间窗结束后检查摘要与失败、首次根、命中与在途状态。不要用服务累计写入数代替独立用户统计。

实验保护包括本机回环、私有 Unix RPC、独立进程和可用盘不足 5 GiB 或实验块库超过 6 GiB 时停机。未自动回收 pin，达到存储阈值须按实验保留计划处理。停止时只操作 ipfs-preheat70 单元，保留实验数据。

## 已部署的香港实例

2026-12-20，使用专用 systemd 单元 ipfs-preheat70.service，代码 /opt/ipfs-preheat70，状态 /var/lib/ipfs-preheat70。开机启动。两端程序版本记录在 docs/results/r70-build.sha256。检查方式如下，在香港服务器本地执行。

    systemctl is-active ipfs-preheat70
    systemctl is-enabled ipfs-preheat70
    systemctl show ipfs-preheat70 -p MemoryCurrent -p NRestarts
    curl -fsS http://127.0.0.1:18710/health
    cat /var/lib/ipfs-preheat70/ready.json
    du -sh /var/lib/ipfs-preheat70/demand

读取代币时使用 /tokens/solana/ 加完整 mint，核对响应中的 token 与原始 mint 精确相同。原 fetchd 的 token 索引对字符串统一转成小写，不宜用大小写变化后的地址作为可信映射。Gateway 的地址从 ready.json 读取，每次重启可能变更。使用单元内服务时保留回环限制。实验脚本 ab-ready.json 仅为第二轮对照时的地址快照，不作为服务入口。

用户 A/B 采集均从独立 Solana processed 通知启动。research/rounds/r70/metrics.py 读取单个运行目录，combine.py 合并多轮，timing.py 复算在途任务年龄。view.py 生成单轮静态离线对照图，无外部依赖。/health 在线不保证每个上游健康；定期检查 feed_mints 和 image_ok 是否增长。存储保护触发会停机，不做自动删库。
