# ipfs-accelerator v0.1.3 外接 IPFS 试点

运行环境为 Linux x86_64 与 Docker Compose v2。只启动 accelerator，一个容器内运行 Go 定向下载和 Python fetchd，默认关闭实验广告采样。使用 host 网络，宿主机 127.0.0.1 对容器可达。仅在可信宿主机使用，禁止把 RPC 开到公网。不创建、重启或调整已有节点，不挂载其仓库。启动后会写入块、导入 CAR、执行 pin/add 并消耗带宽和磁盘。首次请指向可写的独立测试 Kubo，勿直接指向生产。

## 一条命令

默认端口可直接运行 `docker compose up -d`。不需要 .env、up.sh 或额外启动 IPFS 容器。需要自定义时，首次用 `cp -n .env.example .env` 保留现有配置，修改后再运行同一命令。用 `docker compose ps` 确认 healthy，自动化部署可加 `--wait --wait-timeout 100`。如果节点还没启动，加速器会等待并重试。

标准地址为 RPC http://127.0.0.1:5001 和网关 http://127.0.0.1:8080。若不同，将 .env.example 复制成同目录 .env 并编辑地址，RPC 不加 /api/v0，网关不加 /ipfs。只支持 HTTP 数字 IPv4 回环地址和 localhost，不能使用包含认证信息、路径或查询字段的 URL。已有 Kubo 在其他容器中时，请先确认其 RPC 和网关已通过宿主机回环端口可达。两个端点须指向同一个节点。Compose 的环境变量可覆盖 .env。

    IPFS_API=http://127.0.0.1:5001
    IPFS_GATEWAY=http://127.0.0.1:8080
    API_PORT=18711
    ENABLE_FEED=1
    ENABLE_ADS=0
    LOG_LEVEL=INFO
    LOG_MAX_SIZE=10m
    LOG_MAX_FILES=3
    COMPOSE_PROJECT_NAME=ipfs-accelerator-external

在发布目录执行以下命令，首次镜像不存在时自动构建。主机需要能拉取固定 Python 基础镜像，发布目录已含 Go 可执行文件和 wheel，无需本机 Go 或 pip。源代码仓库根目录同样支持该命令，首次构建还需下载 Go 构建镜像和模块。Docker 权限不足时使用 sudo。

    docker compose up -d

完全离线的新机需先从可信渠道核对发布清单摘要，再执行一次 sha256sum -c SHA256SUMS 和 docker load -i image.tar。镜像已导入后启动命令不变。镜像没有内置 Kubo。服务访问新币流和内容源仍需出站网络。更新源码后使用 docker compose up -d --build --wait。升级自 v0.1.0 时请先停用旧项目或换 API_PORT，不自动复用旧块仓及去重记录。

## Kubo Bootstrap 可选配置

默认不主动连接或更改 Kubo 的引导列表。需要补充节点时，把以下两行放入部署目录的 .env，执行 `docker compose up -d`。示例为 2026-12-21 从 _dnsaddr.bootstrap.libp2p.io 查询并在隔离 VM 验证的公开节点。建议优先配置自己信任且能稳定提供 DHT 引导的节点。

    IPFS_BOOTSTRAP_PEERS=/dnsaddr/sg1.bootstrap.libp2p.io/p2p/QmcZf59bWwK5XFi76CZX8cbJ4BhTzzA3gU1ZjYZcYW3dwt,/dnsaddr/sv15.bootstrap.libp2p.io/p2p/QmNnooDu7bfjPFoTZYxMNLWUQJyrVwtbZg5gBMjTezGAJN
    IPFS_BOOTSTRAP_PERSIST=0

- 每个地址需包含传输或 dnsaddr 和末尾的 /p2p/PeerID。逗号分隔，按完整地址去重，最多 16 个。配置错误时引擎拒绝启动。
- 默认 0 仅启动时异步请求 swarm/connect 一次，不保证长连。不可达或端点权限受限时记警告，预热继续运行。
- 显式设为 1 会调用外部 Kubo 的 bootstrap/list 和 bootstrap/add，追加缺少的地址并复查，保留原有条目和 auto。仅比较配置字符串，不展开 auto。暂时无需持久化时请保持 0。清空地址或恢复 0 不会撤销已写入的配置。Kubo 0.43.2 启用 auto 时可能不支持逐条移除，请提前做好节点配置回退准备。
- 日志事件 bootstrap_connected、bootstrap_connect_failed、bootstrap_persist、bootstrap_persist_failed 分别表示连接成功、未确认连接、追加数量、写入或复核失败。可以用本机 ipfs bootstrap list 查看配置，用 ipfs swarm peers 查看实际连接。
- 引导帮助节点加入网络。它与加速器定向 Bitswap 请求独立，无法保证节点持有目标图片。测试机默认已连接示例两节点，未测出额外加速。

## 日志和检查

    docker compose ps
    docker compose logs -f --tail 100 accelerator
    curl -fsS http://127.0.0.1:18711/health
    curl -fsS 'http://127.0.0.1:18711/images?limit=5'

仅绑定本机的查询服务不提供鉴权。健康检查包含 RPC id、网关 TCP、引擎 socket 和查询 API，不能证明源已连通、网关内容可读或两端点属于同一节点。不可达时等待并重试；运行中断开由健康检查和请求错误反映。请确认 heartbeat 中 mints 和 images 持续变化。仅在无新币时不增长不能判故障。

默认 stdout 输出 JSON，按 mint 跟踪 ingress、preheat，feed_reconnect 记录断流，heartbeat 每 30 秒报告累计计数、队列和 fetchd 进程占用的 CPU 核数。LOG_LEVEL 支持 DEBUG、INFO、WARNING、ERROR。Docker 日志轮转默认 3 × 10 MB，通过 LOG_MAX_FILES 和 LOG_MAX_SIZE 设置。不要把原始日志发送到外部。

|字段|说明|
|---|---|
|parse_us / early_ms|解析微秒数和从收包到尝试投递 Go 预热的毫秒数，early_offered 表示是否投递|
|dispatch_ms / queue_ms|收包到首次 worker 开始，以及本次入队至出队时间|
|worker_cpu_ms / worker_ms|当前工作线程 CPU 与墙钟耗时，不含其他线程的 CPU|
|meta_ms / image_stage_ms / pin_ms|元数据与图片阶段，pin 可能与下载重叠，不能简单相加|
|ready_ms|预热提示至完成标记，包含重试，不代表用户链上请求延迟|
|reason / retry_s|失败阶段及重试间隔，空值表示无计划重试|

以 /tokens/solana/<mint> 获取 meta_cid 和 cid。业务仍通过已有 Gateway 访问 /ipfs/<CID>，按顺序解析 metadata 和读取完整原图。可运行 python3 check.py <已就绪mint> 做热读复核。单独执行 Python 时需向进程导出自定义 API_PORT 和 IPFS_GATEWAY。容器保持独立 SQLite 卷，日志和统计可用；没有现成节点时不会自动创建。

## 边界与运维

默认只处理 PumpDev 的 IPFS 根 CID，HTTPS 外链和子路径未覆盖。直接访问外部 Gateway 时，不会触发旧内嵌网关的 /v1/demand 回调或返回 X-Accelerator-Flight。利用已有节点内已写入的块和 Kubo 自身请求合并，实际速度以现场验收为准。ENABLE_ADS=1 打开有界广告探测，发生限流则停止可选任务。其磁盘检查仅能看到容器状态卷，需独立监控外部 IPFS 磁盘。

停止使用 docker compose down，保留状态卷。停止加速器不会清理外部节点的 pin；不要用 down -v 清理业务数据。更换节点时设置新的 COMPOSE_PROJECT_NAME 避免旧映射和去重记录影响新节点。v0.1.3 仅用于试点，尚未稳定达到全量 P50 < 200 ms。
