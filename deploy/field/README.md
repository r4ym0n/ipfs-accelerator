# ipfs-accelerator v0.1.0 现场试点

支持 Linux x86_64、Docker Engine、Docker Compose v2（需要 up --wait）和 sha256sum。VM 实测 Docker 29.1.3、Compose 2.33.1。建议预留至少 2 核、4 GiB 内存和 20 GiB 可用盘。镜像可离线载入。获取新币需要出站 DNS、HTTPS、WSS 和 IPFS 对等连接。无需开放公网入站。

## 一键启动

将整个发布目录放在独立路径，使用有 Docker 权限的用户在目录内运行。首次请从可信渠道核对 SHA256SUMS 文件摘要。校验文件用于检测损坏，没有签名。默认项目 ipfs-accelerator，先确保没有同名部署或占用端口。脚本会复用已有同名项目和卷。

    ./up.sh

没有 Docker 权限时用 sudo ./up.sh。需要自定义项目和端口时使用同一目录的 .env，例如 COMPOSE_PROJECT_NAME=ipfs-site、API_PORT=18712、GATEWAY_PORT=18081，每行一项。请保持项目名稳定。修改配置后再执行 ./up.sh。

## 验证和使用

    docker compose ps
    curl -fsS http://127.0.0.1:18711/health
    curl -fsS 'http://127.0.0.1:18711/images?limit=5'

health 检查能否服务，源可用性另看 counters.feed_connected、feed_mints、feed_unsupported、image_ok 和 sources.last_errors 的变化。等待新币后，按实际 mint 访问 /tokens/solana/<mint>，读取 meta_cid、cid 和 gateway_url。业务顺序为 GET http://127.0.0.1:18080/ipfs/<metadataCID>，解析 image，再 GET 同一网关的 /ipfs/<imageCID> 并读完。网关仅接受根 CID。X-Accelerator-Flight 可能为 local_root、start 或 join_*。只有原图读完才算完成。

有 Python 3.10+ 可运行 python3 check.py <已就绪的mint> 核验链接、摘要和两步耗时。自定义端口时同时向该脚本传入 API_PORT 和 GATEWAY_PORT 环境变量。这是热读检查，不能代替从 WebSocket 到达开始的验收。

## 范围与边界

默认接 PumpDev 新币流，主要服务 Solana 上 IPFS 根 CID metadata 和图片。普通 HTTPS、子路径及其他发射台暂不接入。定向 Bitswap 与 Kubo、网关回源并行。独立嵌入式 Kubo，每次启动采用临时身份，本地块仓与 SQLite 保存在项目 state 卷。管理接口仅限容器内私有 Unix socket。主机端口仅绑定 127.0.0.1，服务无用户鉴权，禁止直接公网开放或接入不受信任的容器网络。

实验性广告预热默认关闭。仅在隔离测试中设置 ENABLE_ADS=1。它从固定 Pinata 发布者读取广告、验证块、探测小页最多 2 条或大页 1 条，最多每秒 1 次，队列积压或低磁盘时跳过。仅把经校验的候选交给低优先级预热，无法保证图片就绪。遇访问限制关闭可选任务，主服务继续。ENABLE_FEED=0 只关闭 PumpDev 订阅，不阻止网关按需下载。

## 运维和回退

    docker compose logs --tail 60 accelerator
    docker compose stop
    docker compose start
    docker compose down

down 保留命名卷。禁止使用 down -v 清理业务数据。回退时停掉当前项目，用旧版本独立目录、项目名、原卷重启，不混用不同版本的卷。备份应在停止写入后进行。临时节点身份不会恢复，不承诺长期 pin 的完整性。没有自动数据淘汰，定期检查 docker system df -v 和 df -h，低磁盘时停止采集并迁移卷。当前版本限现场试点，全量端到端 P50 < 200 ms 尚未稳定验收。
