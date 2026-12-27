# ipfs-accelerator v0.4.0-rc.5 外接 IPFS 试点

运行环境为 Linux x86_64 与 Docker Compose v2。默认只启动 accelerator，一个容器内运行 Go 定向下载和 Python fetchd，默认开启实验广告采样及 Filebase 兜底，只用于公开内容。使用 host 网络，宿主机 127.0.0.1 对容器可达。仅在可信宿主机使用，禁止把 RPC 开到公网。不创建、重启或调整已有节点，不挂载其仓库。启动后会写入块、导入 CAR、执行 pin/add 并消耗带宽和磁盘。首次请指向可写的独立测试 Kubo，勿直接指向生产。

## 选择部署模式

首次部署用 `cp -n .env.example .env`，设置 Kubo 地址和 APP_MODE。日常模板只有 20 项。高级参数按需从 `.env.advanced.example` 添加到同一个 .env，无需加载第二份文件。

|APP_MODE|业务网关|事件订阅|IPNI|
|---|---|---|---|
|preheat|关|开|按 INTAKE_IPNI_ENABLED|
|gateway|开|关|关|
|full（新模板默认）|开|开|按 INTAKE_IPNI_ENABLED|

三种模式都保留本机查询与健康检查服务。gateway 仍会按需取块、写回 Kubo，并在增强请求解析到图片后尝试提前取图。full 默认订阅 Solana 和 BSC Flap，并开启实验性 IPNI 采样。开启 ACQ_LOGO_PREWARM_ENABLED=1 将事件同时投递到统一增强缓存。GATEWAY_PINATA_ENABLED 默认为 1。GATEWAY_PINATA_HOST 留空时跳过专属 HTTP 竞速并记录 missing_pinata_host。GATEWAY_MODE 仅选择原图或增强展示策略，不能启动服务。

升级时保留已有 .env 和 COMPOSE_PROJECT_NAME，但 Intake/Acquisition 变量已按层重命名为 `INTAKE_*` / `ACQ_*`；旧 `PREHEAT_*` 不再读取。若旧变量仍非空，配置检查或启动会直接报 `invalid_configuration`，field 是旧名、reason 是 `renamed`，hint 给出新名；升级前必须按下文“旧变量速查”手工改名并删除旧名。未设置 APP_MODE 但指定了旧 ENABLE_GATEWAY 或 ENABLE_FEED 时，保留旧总开关组合，日志标为 auto。三者均缺省时进入 full。旧文件缺少的选项会采用新默认值，尤其要核对 BSC、广告、Filebase 和已有专属域名的用量。显式 APP_MODE 优先于旧总开关。仅做广告时省略 APP_MODE，显式配置 ENABLE_GATEWAY=0、ENABLE_FEED=0 和 INTAKE_IPNI_ENABLED=1。切换前先检查旧 GATEWAY_BIND、已启用的来源及其他付费开关。新模板不要覆盖合并进旧配置。

Compose 读取 .env 或宿主机变量时，同名以宿主机为先，显式空值也优先。Kubo、Gateway 等少数非 Intake 字段仍保留既有别名优先级；Intake/Acquisition 只读取 `INTAKE_*` / `ACQ_*` 新名。Compose 只把非空旧 Intake/Acquisition 变量的“名字”传入容器用于报错，不传旧值，旧值不会生效。容器内部也使用新字段，日志和校验错误会显示新名。模块变量在 Compose 解析阶段展开，临时测试用 `APP_MODE=full INTAKE_BSC_ENABLED=1 docker compose run --rm --no-deps --entrypoint python accelerator settings.py`。不要用 run 的 -e 传入仅在 Compose 层解析的部署别名。源码更新先执行 `docker compose build accelerator`，使用配套镜像与 Compose 文件。使用 `docker compose up -d accelerator` 应用修改。

## 配置按作用域速查

先决定业务读哪个入口，再选是否提前抓取。下表相对 .env.example 默认值列出改动。KUBO_API 与 KUBO_GATEWAY 始终指向同一台原 Kubo。API_PORT 只用于状态和查询。

|用途|需设置的变量|业务读取|
|---|---|---|
|只预热原图|APP_MODE=preheat，若仅需 Solana 再设 INTAKE_BSC_ENABLED=0、INTAKE_IPNI_ENABLED=0|原 Kubo，受益于已写入的块|
|只做按需加速|APP_MODE=gateway|加速器 GATEWAY_PORT|
|双链预热和增强展示|APP_MODE=full、INTAKE_SOLANA_ENABLED=1、INTAKE_BSC_ENABLED=1、ACQ_LOGO_PREWARM_ENABLED=1|加速器 /ipfs_v2/{CID}|
|Logo 专用旧客户端|上行再设 GATEWAY_MODE=aggressive|加速器 /ipfs/{CID}，根图片可变为 WebP|

### 功能对照

|配置或机制|按需网关|后台预热|
|---|---|---|
|ENGINE_PEERS、ENGINE_EXTRA_PEERS|Go 定向 Bitswap，与 Kubo 竞速|同一引擎，可共享在途任务及已写回块|
|ENGINE_IMAGE_PREFETCH_MB、ENGINE_DAG_BATCH|Go 从 metadata 提前取图的预算、可选批量取块|同一 Go 下载路径。普通 warm 上限独立|
|ENGINE_COPYCAT_*、ENGINE_SPECULATIVE_CACHE_*、GATEWAY_COPYCAT_*|复用已验证任务/完整 HTTP 文件，预算分层隔离|copycat 重复事件优先命中热缓存；speculative 不挤占热缓存|
|METADATA_CACHE_ENTRIES|不影响按需网关|fetchd exact metadata 解析缓存，命中后直接复用 image 绑定|
|ENGINE_UNIXFS_PATHS|/ipfs/ 精确子路径，始终原字节|按原路径解析、写块并固定，网关关闭也可用|
|GATEWAY_MAX_FILE_MB|Go 按需加速阈值，超限回退 Kubo|不调整普通预热上限|
|GATEWAY_FILEBASE_FALLBACK|demand 冷读是否允许使用公共 Filebase fallback；下载层从任务开始即竞速 trustless HTTP|原图预热默认由同一 Go 引擎执行可校验 HTTP 竞速|
|INTAKE_SOLANA_ENABLED、INTAKE_BSC_ENABLED 和子源|不影响用户按需读取|决定订阅来源和原图预热|
|INTAKE_IPNI_ENABLED|不参与前台竞速|IPNI 采样、统一 speculative admission 和候选预热|
|ACQ_LOGO_PREWARM_ENABLED|关闭时仍会在增强读取 metadata 后提前取图|开启后将入队事件的根 CID 投递到增强缓存，需要事件源和目标|
|GATEWAY_PINATA_ENABLED、GATEWAY_PINATA_HOST、GATEWAY_PINATA_RPM、GATEWAY_METADATA_DELAY_MS、GATEWAY_LOGO_DELAY_MS|增强入口专属 HTTP 竞速|统一增强预热共享额度。原图预热和 Bitswap 预连不受此开关控制|
|GATEWAY_LOGO_SIZE、GATEWAY_LOGO_QUALITY|增强缩略图输出|统一增强缓存同样使用，不改变写入 Kubo 的原图|

原图和增强图分别保存在 Kubo 与进程内存。原 Kubo 直读不会使用增强缓存。fetchd 的 exact metadata 解析缓存保存在状态 SQLite，只证明 immutable metadata 的 image 绑定，不证明图片当前仍可取。预热和增强竞速仍可能向外部发送 CID，关闭专属 Pinata 或网关 Filebase 不等于停止所有外部访问。每个公开入口仅供受信客户端使用。

启动时查看 effective_features，或先运行下文的 settings.py。gateway 显示统一入口开关，preheat.sources 显示配置的订阅来源，logo_target 为 off、unified 或 legacy_target，shared 显示共享引擎配置，inactive 给出部分开关被跳过的原因。这里反映配置，连通性和真实命中另看 feed_connected、gateway_read、unified、logo_feed。旧 logo profile 的运行状态不在主容器内探测。旧服务独立使用 GATEWAY_PINATA_HOST 与 GATEWAY_PINATA_RPM，GATEWAY_PINATA_ENABLED 只管统一入口。

原图 ab 工具请求 /ipfs/ 并校验原始摘要，请用 standard 模式。增强缩略图与原图摘要会不同，比较展示速度应按 R213 分别解码并统计截止时间内的完成数。

## 一条命令

默认端口可直接运行 `docker compose up -d`。不需要 .env、up.sh 或额外启动 IPFS 容器。需要自定义时，首次用 `cp -n .env.example .env` 保留现有配置，修改后再运行同一命令。用 `docker compose ps` 确认 healthy，自动化部署可加 `--wait --wait-timeout 100`。如果节点还没启动，加速器会等待并重试。

标准地址为 RPC http://127.0.0.1:5001 和网关 http://127.0.0.1:8080。若不同，将 .env.example 复制成同目录 .env 并编辑地址，RPC 不加 /api/v0，网关不加 /ipfs。默认支持 HTTP 数字 IPv4 回环地址和 localhost，不能使用包含认证信息、路径或查询字段的 URL。已有 Kubo 在其他容器中时，请先确认其 RPC 和网关已通过宿主机回环端口或下述 docker0 地址可达。两个端点须指向同一个节点。Compose 的环境变量可覆盖 .env。

    KUBO_API=http://127.0.0.1:5001
    KUBO_GATEWAY=http://127.0.0.1:8080
    API_PORT=18711
    APP_MODE=full
    INTAKE_IPNI_ENABLED=1
    LOG_LEVEL=INFO
    LOG_MAX_SIZE=10m
    LOG_MAX_FILES=3
    COMPOSE_PROJECT_NAME=ipfs-accelerator-external

在发布目录执行以下命令，首次镜像不存在时自动构建。主机需要能拉取固定 Python 基础镜像，发布目录已含 Go 可执行文件和 wheel，无需本机 Go 或 pip。源代码仓库根目录同样支持该命令，首次构建还需下载 Go 构建镜像和模块。Docker 权限不足时使用 sudo。

    docker compose up -d

完全离线的新机需先从可信渠道核对发布清单摘要，再执行一次 sha256sum -c SHA256SUMS 和 docker load -i image.tar。镜像已导入后启动命令不变。镜像没有内置 Kubo。服务访问新币流和内容源仍需出站网络。更新源码后使用 docker compose up -d --build --wait。升级自 v0.1.0 时请先停用旧项目或换 API_PORT，不自动复用旧块仓及去重记录。

## 可选只读加速入口

开启后，同机应用可通过 127.0.0.1:18080 请求 /ipfs/<CID>。保留原 KUBO_GATEWAY 指向 Kubo，不能指回加速入口。原有查询 API、预热和 Kubo 端口都保持不变。GATEWAY_BIND 默认 127.0.0.1，可显式设置为 0.0.0.0 监听所有 IPv4 网卡。使用 host 网络，无需 ports 映射。入口无内置认证，启用前请用安全组或主机防火墙限制到可信客户端，避免直接暴露给公网。远端客户端使用宿主机实际地址。查询端口、私有控制 socket 以及 Kubo 上游地址不随此项改变。健康检查与同机 ab 始终使用回环。

    APP_MODE=full
    GATEWAY_BIND=127.0.0.1
    GATEWAY_PORT=18080
    GATEWAY_MAX_FILE_MB=8

升级至新版本后运行以下命令。CID 应为你要查的 metadata 或图片根。

    docker compose up -d --build --wait
    curl -sS -D - -o /dev/null "http://127.0.0.1:18080/ipfs/$CID"
    docker compose logs --tail 100 accelerator | grep gateway_read

入口支持 GET、HEAD 和单文件 Range 读取。阈值内范围请求仍会读取完整文件。面向 SHA2-256 的 raw 和 UnixFS dag-pb 根 CID，GATEWAY_MAX_FILE_MB 为 1–16 的整数，默认 8 MiB。超过阈值后由本机 Kubo 流式返回，日志 winner 为 kubo_stream。可按下文开启普通目录子路径。入口不提供目录列表、查询参数、IPNS、写操作或 RPC。使用这些功能时继续访问 Kubo。只在受信应用内使用，未实现对外认证或跨域策略。服务退出后需要应用切回原 Kubo。

先复用 TTL 内已完成校验并成功写回的引擎任务，确认、需求与链上重试任务默认热缓存 300 秒，speculative 默认低优先缓存 30 秒，两层预算隔离。未命中时，每个新的共享读取任务向本机 Kubo 发起 GET，已有同 CID 的下载任务则同步加入。若 5 ms 后仍未读完，或 Kubo 先返回读取错误，尝试启动有并发上限的定向下载。先拿到的完整结果返回。定向路径逐块校验并写入原节点，按链接顺序组装文件，按需写入不自动永久 pin。预热走原有 pin 流程。客户端断开不取消共享任务。独立读取任务最多 min(24, floor(96 / 阈值 MiB)) 个，4 MiB 时 24 个，16 MiB 时 6 个，新 CID 可在另外 96 个名额中排队最多 150 ms，含在取数预算中。共享同一在途 CID 的附加等待者全进程最多 128 个，分别计数，超过相应上限时返回 503。共享取数预算从任务启动计 GATEWAY_READ_DEADLINE_MS（默认 5000 ms，500–10000），后来加入的读者继承剩余时间。全部等待者退出后取消 Kubo 和 HTTP 读取，已准入的独立 Bitswap 任务最多运行 6 秒。阈值内完整缓冲文件。超限时信任配置的 Kubo，普通 GET 直接复用上游响应，未知长度需先读到阈值加一字节。并发跟随者和带条件、Range、HEAD 的读取可能重新请求 Kubo。识别超限后使用 30 秒空闲保护，客户端总超时仍由调用方设置。若内部 deadline 内还无法判断文件大小，仍可能 504；实际预算见响应头 X-Accelerator-Deadline-Ms 与 gateway_read.deadline_ms。启动日志 gateway_enabled.max_file_mib 可核对生效值。流式响应请看 sent 和 write_failed，bytes 只计缓冲结果。

新部署默认启用 GATEWAY_FILEBASE_FALLBACK=1。它只表示 demand 冷读允许把 CID 披露给公共 Filebase fallback；允许时下载层从任务开始就把 Filebase CAR/raw 与 Bitswap、pump/flap upstream 一起竞速，不再存在 1.5 秒后的旧 raw、单叶或整文件 fallback。设为 0 时 demand 不使用公共 Filebase，但仍可竞速 pump/flap；confirmed/speculative 预热任务的公共 fallback 由 IPFS_FALLBACK_GATEWAYS 独立控制。所有 HTTP 内容都必须通过 CID/UnixFS 校验后才交付或写回。目录、查询参数和超限文件不使用此兜底，不得用于私有内容。

同一 CID 在相邻失败间隔不超过 30 秒的情况下连续失败两次后，依次退避 250、500、1000、2000 ms，最多 2 秒，成功即清除。只计 404、410、429、502 和 504，最多 1024 项。等待期间快速返回 503，gateway_reject.reason 为 retry_later。等待机会上限内的恢复探测由下一次真实请求触发，不会自动反复发请求。503 仍是失败。代理不要无限重试。

同一 CID 并发读取共用上游，gateway_read 的 shared 表示加入共享任务，gateway_cancel 记录客户端取消。busy 表示竞速槽满，未向外请求。单个客户端主动取消不等于网关返回 504。X-Accelerator-Flight 的 kubo_first 表示未启动额外取块，start 表示新任务，join_warm、join_early 和 join_demand 表示复用已有任务，busy 表示竞速槽满，仍保留 Kubo 读取。X-Accelerator-Winner 标注返回字节由 kubo、bitswap、upstream、filebase、pinata、union 或 cache 提供；filebase 表示公共 fallback trustless lane，upstream 表示符号化发射台上游，union 表示多块 dag-pb 由多条已校验 transport 的互补块合成。Kubo 也可能读到竞速时写入的块。X-Accelerator-Written 和 X-Accelerator-Age 分别是加入时已写入的块字节数和任务年龄毫秒。X-Accelerator-Deadline-Ms 是共享读取实际内部预算，X-Accelerator-Queue-Ms 是读槽排队耗时。gateway_read 中 queue_ms 记录共享任务排队，warm_lead_ms 在 join/recent 复用任务已 ready 或 direct join 完成后给出，并同时作为 X-Accelerator-Warm-Lead-Ms 返回；正数表示任务在请求前已 ready，负数表示请求先到达。fetch_ms 统计当前请求等待结果的时间。status、sent、write_failed、canceled 和 total_ms 记录服务端响应情况，不能证明客户端实际收到全部内容。

## IPNI 广告预热

INTAKE_IPNI_ENABLED 默认 1，gateway 模式强制关闭。仅在预热队列为空且状态卷可用空间不少于 2 GiB 时探测。watcher 直接跟随公开 `/head`，启动按 INTAKE_IPNI_BACKFILL_ADS（默认 400，上限 2000）回补 PreviousID；INTAKE_IPNI_CHECKPOINT_FILE（默认 /data/ipni-watcher-checkpoint.json）保存扫描断点，重启或停机后从断点继续回补而不是丢失覆盖，稳态回补 8 条；所有首次见到的 sha2-256 entries multihash 按 fresh-first 去重入队，不再每页随机抽 1–2 个。探测走 gateway-v3.pinata.cloud，独立于专属域名和 RPM；默认 24 worker 共享 32 次/秒上限，429 自动冷却 60 秒，401/403 停止。HTTP 404 默认用本地 Kubo 通过预连 Pinata Bitswap peer 做最多 256 KiB 的 block/get 兜底。R272 实测 warm 42/217（19.35%）image CID 可早于 PumpDev 事件验证，命中 P50 领先约 113 秒，但约 97% probe 是噪声且 16/s 未清空队列；需要减少外部请求时先调低 INTAKE_IPNI_PROBE_RATE_PER_SEC/WORKERS，或设 INTAKE_IPNI_ENABLED=0 全关。

IPNI watcher/probe 作为 fetchd 内的 `ipni-ads` source adapter 运行。探测只负责给未类型化的 DA multihash 分类和校验；可用 image 结果封装成 `source=ipni, trust=speculative` 的 `Signal`，进入统一 admission，接受 source+trust 限速和短期内容去重，不建立 token 绑定，也不访问 metadata 中的 URL；metadata 只有未能直接写回本机 Kubo 时才需要再走同一 admission 下载。

已验证的单块 token metadata 仍先按原 CID 做哈希校验并 `block/put?pin=false` 写入本机 Kubo；写成功时不再让引擎重复下载 metadata。写入失败时才把 metadata CID 交给统一 speculative prewarm。解析出的 IPFS image CID 始终经统一 admission 并行预热。检查 advertisements 日志中的 `meta_block_written`、`meta_written`、`intake_unbound_speculative`、`intake_unbound_duplicate`、`intake_unbound_rate_limited`、`image_task_offered` 和 `meta_task_offered`。

## BSC 和 Solana

第一阶段完整 source 矩阵、trust 语义和运维边界见 [Intake 能力手册](../../docs/INTAKE.md)。

预热模式默认启用 Solana 和 BSC。APP_MODE=preheat 或 full 时启用链订阅，gateway 会同时关闭订阅和 IPNI。仅运行 BSC 时把 INTAKE_SOLANA_ENABLED 改为 0。pump.fun 与 Flap 分别额外使用 pump.mypinata.cloud、flap.mypinata.cloud 做已校验竞速上游；它们只提供候选字节，不跳过 CID 校验。

    INTAKE_SOLANA_ENABLED=1
    INTAKE_SOLANA_PUMPDEV_WSS_ENDPOINT=wss://pumpdev.io/ws
    INTAKE_SOLANA_LOGS_WSS_ENDPOINT=
    INTAKE_SOLANA_GRPC_ENDPOINT=
    INTAKE_SOLANA_GRPC_TOKEN=
    INTAKE_SOLANA_PREPROCESSED_WSS_ENDPOINT=
    INTAKE_BSC_ENABLED=1
    INTAKE_BSC_FLAP_ENABLED=1
    INTAKE_BSC_FLAP_WSS_ENDPOINT=wss://bsc-rpc.publicnode.com,wss://bsc.drpc.org
    INTAKE_BSC_FLAP_STALL_SECONDS=120
    INTAKE_BSC_FLAP_RPC_ENDPOINT=https://bsc-rpc.publicnode.com
    INTAKE_BSC_SHRINE_ENABLED=0
    INTAKE_BSC_FOURMEME_ENABLED=0

Flap 默认通过 eth_subscribe 订阅 BSC 主网创建事件，校验 chain ID 56、合约和事件主题，丢弃 removed 日志。INTAKE_BSC_FLAP_WSS_ENDPOINT 可用英文逗号配置多个 WebSocket，默认 publicnode 与 drpc 并行订阅，入队前仍按 token 去重。任一 WSS 断开都会独立重连，不保证补齐断线期间或重组事件。若某个 Flap 订阅在 INTAKE_BSC_FLAP_STALL_SECONDS（默认 120 秒，10–600）内没有任何匹配日志，判定为静默失效并断开重连。显式写 INTAKE_BSC_FLAP_WSS_ENDPOINT= 可切换为 HTTPS RPC，每 2 秒查一次，首次回看 16 个区块及当前块。使用不含凭据的地址。BSC 的合约地址和事件主题目前固定为 Flap TokenCreated；没有通用 EVM filter 或 pending 交易订阅配置。

Solana 默认使用 INTAKE_SOLANA_PUMPDEV_WSS_ENDPOINT 的 PumpDev/PumpPortal 兼容新币流，可英文逗号配置多个兼容端点；PumpDev 对同一出口 IP 的重复连接可能主动关闭，冗余源应使用不同服务或出口。INTAKE_SOLANA_LOGS_WSS_ENDPOINT 可追加标准 Solana JSON-RPC WebSocket；服务向每个端点发起 `logsSubscribe`，用 `mentions` 过滤 pump.fun create/create_v2 经过的 mint-authority PDA，并按 processed commitment 解码创建事件。该过滤器避免把买卖交易拉入 intake。低延迟场景可在这里直接配置 Helius LaserStream WebSocket（例如 `wss://mainnet.helius-rpc.com/?api-key=<API_KEY>`）；它仍使用标准 `logsSubscribe`，不需要 transactionSubscribe 或 preconf。含 key 的地址按秘钥管理。

INTAKE_SOLANA_GRPC_ENDPOINT 可同时追加 Yellowstone/LaserStream gRPC，INTAKE_SOLANA_GRPC_TOKEN 必填且只通过 `x-token` metadata 发送，不写入 endpoint。gRPC 服务端过滤为 `account_required=[pump program,mint-authority PDA]`、`vote=false`、`failed=false`、processed commitment；本地解码 create/create_v2 后进入同一 admission。WSS 与 gRPC 是双订阅竞速，不做二选一，先发者建立 token ownership，重复事件按 token 去重。endpoint 例如 `https://laserstream-mainnet-tyo.helius-rpc.com`，但不要硬编码地域：按实际部署网络填写服务商提供的最近 endpoint，也可英文逗号配置多个 endpoint。INTAKE_SOLANA_PREPROCESSED_WSS_ENDPOINT 可再追加 Helius `preprocessedSubscribe` WSS（例如 `wss://beta.helius-rpc.com/?api-key=<API_KEY>`）。这是付费 pre-execution wire-transaction 源，服务端按 pump program + mint-authority PDA 过滤，本地只解码 create/create_v2；输出仅为 `metadata/speculative`；early root 预热在 metadata 验证写入后会本地解析 image 并继续预热 image CID，但不能绑定 token，ownership 仍等待 PumpDev/logs/gRPC confirmed 事件。按 0.1 credits/message 估算成本；R275 10 分钟 443 个 message 约 44.3 credits，具体以 dashboard 为准。英文逗号可配置多源；含 key 的地址按秘钥管理。Solana 没有等价于以太坊公共 pending transaction 的免费订阅，这里不是免费 mempool/pending 订阅；BSC 当前也只订阅链上 logs 事件，不默认开启全量 pending transaction，因为 R249 实测带宽成本高且提前量有限。

### BSC NewBlock Intake

release 镜像另带独立 Go 二进制 `bsc-blockfeed`。它作为标准 downstream peer 连接纯同步 bsc-gateway，接收完整 `NewBlock`，在 accelerator 的第一层解析 Flap/Four.meme/GraFun calldata，并输出 NDJSON `signal` 与 loopback `/status`、`/events`。默认关闭；配置后由同一个 accelerator 容器自动启动并接入统一 admission：

    INTAKE_BSC_NEWBLOCK_ENABLED=1
    INTAKE_BSC_NEWBLOCK_TARGET=enode://<gateway-pubkey>@<host>:<port>

`bsc-blockfeed` 只输出 `source=newblock`、`trust=speculative` 的统一输入信号，不执行 EVM，不直接下载或 pin，也不绑定 token。fetchd 的 loopback NDJSON consumer 把信号交给 `Store.admission`；speculative metadata CID 复用现有 prewarm 路由，Go engine 验证写回 metadata 后会继续解析其中的 image CID 并提前启动图片任务。Flap 的专属 gateway 只作为符号化 upstream hint 参与竞速，最终字节仍按 CID/DAG 校验。confirmed logs/RPC 仍是 token 绑定依据；非 confirmed 信号不进入 token ownership 或持久处理队列。

sidecar 使用 `/data/bsc-blockfeed.key` 固定节点 ID，devp2p listen 保持随机回环端口；gateway 可按稳定 downstream 节点 ID 识别 consumer。日志包含启动配置、稳定 self enode、每条 signal 的 selector/extractor/block delay 和周期 summary；fetchd 另输出 `intake signal`。`/status` 与 `/events` 只监听 `127.0.0.1:16061`。Four.meme 当前只产生 `requestId` 形式的 unknown signal，不能单独预热图片；GraFun 仍只支持保守 plaintext CID。

也可脱离 field 单独联调：

    docker compose run --rm --no-deps --entrypoint /app/bsc-blockfeed accelerator \
      --target enode://<gateway-pubkey>@<host>:<port> \
      --nodekey /data/bsc-newblock.key --jsonl /data/bsc-newblock.jsonl

入队边界只有 Store.admission：各来源先标准化为 Signal，再由同一段逻辑区分 confirmed token ownership 与 speculative prewarm。field 通过显式依赖注入替换 Store、Processor、Solana sources、heartbeat 和 startup hook，不再在启动时 monkeypatch fetchd 全局类或改写 sys.argv。

### Bitswap wantfeed 小范围实验

默认关闭。`INTAKE_WANTFEED_ENABLED=1` 后，Go engine 在现有直连 Bitswap 连接上只读记录远端主动发来的非 cancel `want-block/want-have`，fetchd 通过私有 Unix socket 长轮询 `/v1/want-signals`，把 exact CID 作为 `chain=bitswap`、`kind=unknown`、`trust=hint` 的统一 `Signal` 放入 admission。unknown CID 使用 image 大小预算下载；如果验证后的 root 实际是 metadata，engine 会继续提取并预热其中的裸 CID、`ipfs://` 或 `/ipfs/` image CID。它不响应对方 want、不发送 unsolicited block、不证明对方持有或缺少内容，也不创建 token ownership。

    INTAKE_WANTFEED_ENABLED=1
    # 可选：只连接观察、不参与 outbound race 的 peer 多地址
    ENGINE_OBSERVE_PEERS=/ip4/<host>/tcp/<port>/p2p/<peer-id>

小范围口径：engine 只接受 raw/dag-pb sha2-256 CID，同一 peer+CID 60 秒内重复 want 只进入一次，队列最多 4096 条；fetchd 继续按 source+trust 限速和 60 秒内容去重，并丢弃积压超过 60 秒的 want 信号。`want-<peer>` 会出现在 `ipfs_fetchd_intake_admissions_total` 的 source label，可比较覆盖、重复率和丢弃原因；`ipfs_fetchd_intake_lag_ms_*` 记录的是同窗重复到达时的本机单调时钟差，label 挂在较晚到达的 source 上，不是该 source 的绝对提前量。engine 私有 `/v1/peers` 另按 peer 暴露 `inbound_wants`，顶层暴露 `want_filtered/want_dropped`；这些接口不公开监听。

第一刀默认利用已配置的 Pinata/WN6 连接，实际有效信号主要来自 WN6。要观察 WAA 等高精度需求 peer，使用 `ENGINE_OBSERVE_PEERS`，不要把它加入 `ENGINE_EXTRA_PEERS`；R253 已证明静态扩容 peer 会增加 dont-have 噪声且没有中位速度收益。wantfeed 仍做 CID 级 speculative prewarm；另外可用 `ENGINE_DYNAMIC_PEERS` 配置有供块能力的热点 peer；R264 只验证了 WPt 的直接救援价值，生产先配置 WPt。dynamic peer 平时只观察，只有它在 1 秒内 want 过同一个 exact CID 时才加入该 CID 的 outbound race；激活会延迟约 250ms，避免在 peer 自己尚未取到块时过早拿到 DONT_HAVE。未命中信号时不产生额外 outbound 成本，也不做 push。WAA 仍只应放在 `ENGINE_OBSERVE_PEERS`。

可选的 Shrine 接收 Flap 的 IPFS 提示。Four.meme 每 15 秒取一次公开列表，最多 20 个候选，支持图片 CID 或 static.four.meme 下的简单图片路径，拒绝跨站跳转。CDN 图片由本地 Kubo 生成 CID，meta_cid 为空。列表不等于完整的创建事件流。遇到列表 401、403、429 时停掉此来源，检查 feed_blocked。本次 VM 公开列表返回 403，Four.meme 未完成线上图片验证。Shrine 未作在线验收。

    curl -fsS http://127.0.0.1:18711/health
    curl -fsS "http://127.0.0.1:18711/tokens/bsc/$CONTRACT"

查询使用 0x 开头的 40 位十六进制合约地址，忽略大小写。记录写入前或无记录时返回 404。先检查 status 为 ok，再用 cid 读取网关上的原图。发布目录的 check.py 可接受合约地址。sources.running 表示线程存活，需同时观察 last_errors 和 feed_connected。按 chain、source 和 token 过滤日志。bsc_admitted 计已去重入队数，bsc_ok 和 bsc_failed 计处理结果，失败重试会重复计数。两个链共用队列、下载引擎和 Kubo。

## Kubo 容器端口发布到宿主机 docker0

v0.1.6 起，若宿主机 ip -4 addr show docker0 显示主地址为 172.17.0.1，且已有 Kubo 的 RPC 和 Gateway 已分别发布在该地址的 7002 和 8080 端口，可用下面的 .env 设置。加速器保留 host 网络。

    KUBO_ALLOW_DOCKER0=1
    KUBO_API=http://172.17.0.1:7002
    KUBO_GATEWAY=http://172.17.0.1:8080

开关默认关闭。开启后仅额外接受本机 docker0 的 RFC1918 主 IPv4 地址。容器自身地址、其他网卡和网桥内其他 IP 无效。此设置不会创建端口映射。确保其他容器无法未经授权访问 Kubo RPC。不要把管理接口发布到公网。查询端口 API_PORT 继续绑定回环。修改后先按下节检查，再启动服务。

## 排查 invalid_configuration

在部署目录运行以下命令，检查当前 Compose 解析后的 Kubo 地址、查询端口、开关及启用的 Flap 端点格式。不会启动预热、写入节点或探测网络。它不检查端口占用、Peer 地址或节点连通性。

    docker compose run --rm --no-deps -T --entrypoint python accelerator settings.py

成功输出 configuration OK。失败时按 field 修正 .env 或覆盖它的宿主机同名变量；reason 为 `renamed` 时按 hint 改成新名并删除旧名，端点重复时查看 conflicts_with。KUBO_API 和 KUBO_GATEWAY 需要带 http:// 和端口，使用回环地址或已启用的 docker0 地址，不填 /api/v0、/ipfs、容器名或监听通配地址。API_PORT 使用 1024 到 65535。INTAKE_IPNI_ENABLED 使用 0 或 1。修改后再次校验，通过后执行 docker compose up -d accelerator 使配置生效。若出现 waiting_for_kubo，说明已进入节点连通性检查。

## 加速器自己的 Bitswap 连接

Go 进程启动即并行预连 Pinata WSS 和 WN6 TCP。两者使用独立的远端 Peer ID，WN6 的运营方未核实。每个块向所有配置的源并发发送 WANT_BLOCK，采用首份通过 CID 校验的块。每个源都能看到请求的 CID。建议只追加可信且有实际命中记录的源。

在 .env 修改以下变量后运行 `docker compose up -d`。留空使用内置两源。ENGINE_PEERS 非空时替换内置列表。ENGINE_EXTRA_PEERS 追加到当前列表。以下示例加入 Filebase 作为第三个竞速源，默认关闭。

    ENGINE_PEERS=
    ENGINE_EXTRA_PEERS=/dns4/bitswap.filebase.io/tcp/443/wss/p2p/12D3KooWGtYkBAaqJMJEmywMxaCiNP7LCEFUAFiLEBASe232c2VH

用英文逗号分隔完整 multiaddr，末尾须有 /p2p/PeerID。最多 16 条地址、6 个 Peer ID。同一个 ID 的多条地址合并为一个竞速源。单次后台连接超时 5 秒，失败后从 2 秒退避至最多 60 秒，在线时每 10 秒检查一次。请求到达时仍可立即拨号。日志 accelerator_peer_connected 和 accelerator_peer_retry 包含本机与远端 ID。

通过容器私有套接字读取当前进程的连接状态和累计统计。

    docker compose exec -T accelerator python -c 'import http.client,socket; c=http.client.HTTPConnection("localhost",timeout=3); c.sock=socket.socket(socket.AF_UNIX); c.sock.settimeout(3); c.sock.connect("/run/acc/engine.sock"); c.request("GET","/v1/peers"); print(c.getresponse().read().decode())'

connected 只表示连接在线。verified_wins 是该源最先返回并通过校验的区块数，dont_have 是收到的否定消息数。两者都不能直接换算为图片数。升级自 v0.1.3 可移除 IPFS_BOOTSTRAP_PEERS 和 IPFS_BOOTSTRAP_PERSIST。新版不调用 Kubo 的 swarm/connect 或 bootstrap 接口，也不会撤销已有配置。

## 日志和检查

    docker compose ps
    docker compose logs -f --tail 100 accelerator
    curl -fsS http://127.0.0.1:18711/health
    curl -fsS 'http://127.0.0.1:18711/images?limit=5'

仅绑定本机的查询服务不提供鉴权。健康检查包含 RPC id、网关 TCP、引擎 socket 和查询 API，不能证明源已连通、网关内容可读或两端点属于同一节点。不可达时等待并重试；运行中断开由健康检查和请求错误反映。请确认 heartbeat 中 mints 和 images 持续变化。仅在无新币时不增长不能判故障。

默认 stdout 输出 JSON，按 mint 跟踪 ingress、preheat，feed_reconnect 记录断流，heartbeat 每 30 秒报告累计计数、队列和 fetchd 进程占用的 CPU 核数。启动时 feed_sources 列出实际启用的 source、类型、chain、starting 状态和脱敏 endpoint（只保留 scheme://host[:port]，不含凭据、路径或查询）；随后 feed_connected/feed_reconnect 按 source 报告 connected 或 reconnecting。LOG_LEVEL 支持 DEBUG、INFO、WARNING、ERROR。Docker 日志轮转默认 3 × 10 MB，通过 LOG_MAX_FILES 和 LOG_MAX_SIZE 设置。不要把原始日志发送到外部。

|字段|说明|
|---|---|
|parse_us / early_ms|解析微秒数和从收包到尝试投递 Go 预热的毫秒数，early_offered 表示是否投递|
|dispatch_ms / queue_ms|收包到首次 worker 开始，以及本次入队至出队时间|
|worker_cpu_ms / worker_ms|当前工作线程 CPU 与墙钟耗时，不含其他线程的 CPU|
|meta_ms / image_stage_ms / pin_ms / pin_pending|元数据与图片阶段；已验证写入后 pin 在后台收尾，pin_pending 表示尚未确认完成|
|ready_ms|预热提示至完成标记，包含重试，不代表用户链上请求延迟|
|reason / retry_s|失败阶段及重试间隔，空值表示无计划重试|

以 /tokens/solana/<mint> 获取 meta_cid 和 cid。业务仍通过已有 Gateway 访问 /ipfs/<CID>，按顺序解析 metadata 和读取完整原图。可运行 python3 check.py <已就绪mint> 做热读复核。单独执行 Python 时需向进程导出自定义 API_PORT 和 KUBO_GATEWAY。容器保持独立 SQLite 卷，日志和统计可用；没有现成节点时不会自动创建。

## 边界与运维

PumpDev 默认只处理 IPFS 根 CID。可选路径功能适用于 metadata.image，metadata 自身仍需使用根 CID。直接访问外部 Gateway 时，不会触发旧内嵌网关的 /v1/demand 回调或返回 X-Accelerator-Flight。利用已有节点内已写入的块和 Kubo 自身请求合并，实际速度以现场验收为准。INTAKE_IPNI_ENABLED=1 打开有界广告探测，发生限流则停止可选任务。其磁盘检查仅能看到容器状态卷，需独立监控外部 IPFS 磁盘。

停止使用 docker compose down，保留状态卷。停止加速器不会清理外部节点的 pin；不要用 down -v 清理业务数据。更换节点时设置新的 COMPOSE_PROJECT_NAME 避免旧映射和去重记录影响新节点。v0.4.0-rc.5 仅用于试点，尚未稳定达到全量 P50 < 200 ms。

## 已有旁路升级

保留原 .env 和 Compose 项目名，确认 APP_MODE 为 gateway 或 full，且 AB_BASELINE 为空时 A 直连原 KUBO_GATEWAY。先构建再替换 accelerator，替换期间加速入口和订阅会短暂中断。不要执行 down。Kubo 独立运行。

```sh
git pull --ff-only
docker compose up -d --no-deps --build --wait --wait-timeout 100 accelerator
docker compose --profile ab run --rm --no-deps -e AB_SECONDS=600 ab
```

## 同源 A/B 测速

先确认已有加速网关使用 APP_MODE=gateway 或 full，GATEWAY_PORT 和 KUBO_GATEWAY 与运行中的配置一致。更新代码后在仓库根目录执行以下命令。build 更新本机镜像，不重启运行中的服务。若使用已包含 ab.py 的离线镜像，可跳过 build。

```sh
docker compose build accelerator
docker compose --profile ab run --rm --no-deps ab
```

默认订阅 INTAKE_BSC_FLAP_WSS_ENDPOINT 的 Flap 创建事件 120 秒，不要求开启 BSC 预热。单次改成 60 秒可执行 `docker compose --profile ab run --rm --no-deps -e AB_SECONDS=60 ab`。窗口从订阅成功起算，结束后等待在途请求。单路两跳共用 AB_TIMEOUT（默认 5 秒），并发随 endpoint 数收缩，双臂仍最多 4 对，超载计入 busy。仅支持根 CID，metadata 最多 1 MiB，图片最多 32 MiB。只对配置的网关发 GET，可能填充节点缓存。图片校验文件头和 raw CID 摘要，无像素解码；不跟随 HTTP redirect。

A 使用 KUBO_GATEWAY，B 使用 127.0.0.1 上的 GATEWAY_PORT。同一事件去重后各路并发，各自解析 metadata 并下载原图。若共享 Kubo，预热及回源可同时帮助两边，结果只反映入口差异。可用 AB_BASELINE 指向另一独立本机 Kubo 网关做隔离对照，沿用回环或 docker0 地址限制。

AB_ENDPOINTS 可显式给出完整 endpoint 列表，逗号分隔 2–6 个，支持可选 `name=url`。一旦设置就不再隐式使用 AB_BASELINE 或 GATEWAY_PORT。url 可只是 gateway root，也可以带路径前缀；没有 `{cid}` 时自动追加 `/ipfs/<CID>`，有 `{cid}` 时按模板替换。未命名 endpoint 使用 e1、e2 等名字。非本机 HTTP/HTTPS endpoint 必须显式设置 AB_ALLOW_REMOTE=1；endpoint 不支持账号密码、query、fragment 或认证参数。

```sh
docker compose --profile ab run --rm --no-deps \
  -e AB_ALLOW_REMOTE=1 \
  -e AB_ENDPOINTS='kubo=http://127.0.0.1:8080,acc=http://127.0.0.1:18080,okg=https://fullnode-inner.okg.com/web3/fork/ipfs/rpc' \
  ab
```

上面的 okg 实际请求 `/web3/fork/ipfs/rpc/ipfs/<CID>`。如需完全控制路径，可写 `okg=https://fullnode-inner.okg.com/web3/fork/ipfs/rpc/ipfs/{cid}`。

最后一行 ab_summary 中 unique 为去重新币，skipped 为跳过原因，tested 为实际成对发起的数量。`endpoints` 按名字给出 success_pct、p50_ms、p95_ms 和 errors；`pairwise` 以第一个 endpoint 为 baseline，saved_p50_ms 是 baseline 耗时减目标耗时，正值表示目标更快。`paths` 按 endpoint 名字统计归因头，只有至少返回过一个 X-Accelerator-Winner、Flight 或 Bitswap 的 endpoint 才会出现；完全黑盒的 endpoint 不填噪声。双臂兼容模式下仍保留 A、B、matched、b_saved_p50_ms、a_only、b_only 和 b_paths。b_saved_p50_ms 为配对耗时 A 减 B 的中位数，正值表示 B 快。若 complete=false、没有有效样本、所有 endpoint 均无成功或出现 mismatch，工具返回非零。少量样本不宜外推。

### 判断 Kubo 胜出的原因

ab_summary.paths.<endpoint>.meta 和 image 分别统计 winner、flight 和 bitswap；双臂模式的 b_paths 继续表示第二个 endpoint。winner 是最终交付路径。flight 记录任务来源，如 join_warm 表示加入已有预热。bitswap 是网关选定响应时观察到的任务状态。

- not_started 表示没有接入定向任务，通常是 Kubo 在 5 ms 等待窗口内返回。busy 表示无可用任务位。
- pending 表示返回时尚未取用定向结果，可能稍后成功。用 gateway_read.cid 对照 bitswap_writeback.cid 和时间，查看 result、fetch_ms、written 及 write_ok。
- verified 表示取到校验通过的内容。no_verified_block 表示未取得通过校验的块，不能仅据此认定节点断开。timeout 表示超时，fetch_error 或 assembly_failed 表示取数或组装失败。
- unknown 表示没有收到相应头部，如客户端超时、请求被拒绝或网关仍是旧版。读取阶段耗时不能单独证明某个来源对缓存的贡献。

## 独立双节点 A/B 测速

在源码仓库根目录执行。首次需要编译内嵌 Kubo。此 profile 仅用于隔离实验，离线发行包不含实验镜像。

```sh
docker compose --profile ab-isolated build ab-isolated
docker compose --profile ab-isolated run --rm --no-deps -e AB_SECONDS=120 ab-isolated
```

容器使用独立网络和临时存储，不发布端口，不读取现场 KUBO_API 或 KUBO_GATEWAY。测试会额外运行两个 Kubo 和一个加速器，占用 CPU、内存和公网带宽，建议在测试机上运行。日志 ab_isolation 确认不同节点身份、只在 B 存在的探测块。两边 Kubo 使用相同预连目标。A 直读，B 开启定向 Bitswap 和提前取图，无独立预热订阅和 Filebase。查看 ab_summary。两边共享物理出口，实验衡量整条加速路径的差异。原 ab profile 仍可用于比较现场入口。

网关对 Bitswap 结果完成校验和组装后可直接交付，写回与下载并发。bitswap_writeback 记录 verified、write_ok、written、after_fetch_ms、Bitswap transfers 和 http_transfers。after_fetch_ms 是下载结束后等待写入的时间；http_transfers 按 trustless HTTP lane 记录 request 数与已消费 response payload bytes，用于估算竞速重复下载，不是精确 wire-byte 账单。预热接口仍等待确认。进程退出可能丢失未完成的写入。

## 单端口增强网关

在现有 Kubo 配置基础上设置下面的环境变量。GATEWAY_PORT 保留现有值即可，示例为 7001。默认绑定回环。只在有访问控制的可信网络中使用 0.0.0.0。

```dotenv
APP_MODE=full
GATEWAY_PORT=7001
GATEWAY_MODE=standard
ACQ_LOGO_PREWARM_ENABLED=1
GATEWAY_LOGO_SIZE=240
GATEWAY_LOGO_QUALITY=80
GATEWAY_PINATA_ENABLED=1
GATEWAY_PINATA_HOST=
GATEWAY_PINATA_RPM=60
```

若要参与 Pinata 竞速，在专属网关授权当前机器出口 IP，填入不带协议、路径的 GATEWAY_PINATA_HOST，设置 GATEWAY_PINATA_ENABLED=1。仅用于允许向外部披露 CID 的内容，会产生用量。GATEWAY_PINATA_RPM 为两个阶段在单进程内共享的滚动 60 秒启动尝试上限，重启重置，0 禁用。此限制不控制带宽或实际账单。默认等待本地引擎 25 ms，已识别的图片为 50 ms，可用 GATEWAY_METADATA_DELAY_MS 和 GATEWAY_LOGO_DELAY_MS 调整到 0–300 ms。

    docker compose up -d --build
    docker compose logs -f accelerator

同一个 GATEWAY_PORT 提供两个只读前缀。均支持 GET、HEAD、根 CID，不接受查询参数。启用 ENGINE_UNIXFS_PATHS 后，两个入口均支持精确子路径，/ipfs/ 子路径始终返回原始字节。

|模式|/ipfs/{CID}|/ipfs_v2/{CID}|
|---|---|---|
|standard（默认）|原始字节|自动识别、预取和缩略图|
|aggressive|自动识别、预取和缩略图|相同的增强入口|

在 Logo 专用节点设置 GATEWAY_MODE=aggressive 即可沿用业务原来的 /ipfs/ URL。原 Kubo 的 KUBO_GATEWAY 和 RPC 不受影响。切换时请清理业务反代缓存或换缓存命名空间。增强结果不能作为原图 CID 的字节证明。混合用途的节点请保留 standard。回退时改回 standard 并重新创建 accelerator。

增强入口先查共同的内存缓存和在途任务。已识别图片优先向 Pinata 请求缩略图。首次收到未知 CID 时直接竞速读取内容，无串行 HEAD 探测，可能先取原图。Pinata 响应头标明或已读数据超过 128 KiB 且文件头确认图片格式时，中止原图并在配额允许时请求变体，额外计一次尝试。Go 引擎通过内部 Unix socket 提供原有 Kubo、Bitswap 路径，公开端口不暴露管理 API。metadata 支持 1 MiB 内的 JSON 对象、raw 或规范单块 UnixFS File，校验后按原字节返回，解析 image 字段的根 CID 并预取。客户端继续用相同前缀读取图片即可。ACQ_LOGO_PREWARM_ENABLED=1 额外在 Solana、BSC 事件入队时触发预取，不要求先有用户请求。

图片输出首帧 WebP，保留比例，最长边默认 240（32–512），质量默认 80（1–100）。本地解码支持 JPEG、PNG、GIF、WebP，原图读取限 16 MiB、1600 万像素，Pinata 未知类型限 4 MiB，变体限 512 KiB。两阶段内存缓存合计 1024 条、32 MiB。检查响应头 X-Content-Kind（metadata、logo、original）、X-Accelerator-Winner 和 X-Accelerator-Flight（new、join、hit）。增强路径 winner=kubo 表示本地 Go 引擎，可能由 Bitswap 提供，需结合 gateway_read 判断。增强结果使用独立 ETag，Range 针对实际返回的表示。无法处理时会再次尝试原始路径，可能返回原图或增加等待时间，业务应检查 Content-Type。遇到限流或原图也取不到仍可能失败。

### 兼容 RC.5 的独立入口

旧的 logo profile 仅供尚未迁移的客户端使用。新部署无需单独启动，也无需设置 LEGACY_LOGO_PORT 和 LEGACY_LOGO_METADATA。若启用统一网关，订阅器优先向内置服务投递。独立 profile 的缓存、配额与统一服务分开，避免同时开启。

## DAG-PB 原图试验开关

按顺序单独启用并对照。改动需重建加速器并重新创建测试容器。

- ENGINE_IMAGE_PREFETCH_MB 默认 8，允许 1–16，影响解析 metadata 自动触发的图片预取和 /v1/tasks 的 image 任务。网关按需读取独立使用 GATEWAY_MAX_FILE_MB=8。普通 warm RPC 上限不变。共用在途任务时沿用首个任务的预算。
- ENGINE_DAG_BATCH 默认 auto：root 响应已达到 100 ms 后，才对第一层扁平 raw 子块启用批量请求及多 peer 补取；root 很快的任务继续使用更低延迟的逐块竞速。设为 1 强制批量，0 关闭。网关与大图预取遇到超过 4 MiB 的文件继续使用原四路并发。ab-isolated 可传入此开关，仍关闭外部网关兜底。
- 回退时将 ENABLE_DAG_BATCH 设为 0，ENGINE_IMAGE_PREFETCH_MB 设为 8，其他开关及网关限额恢复试验前的值。

## 原路径图片预热

更新镜像后，默认启用 ENGINE_UNIXFS_PATHS=1。可设为 0 并重新创建 accelerator 关闭。预热只需要原有订阅、加速器内部 socket 和 Kubo，允许 APP_MODE=preheat。KUBO_GATEWAY 仍指向本机 Kubo。原始 /ipfs/ 网关如已启用也支持精确子路径，standard 与 aggressive 均返回子文件原始字节。/ipfs_v2/ 也可按原路径解析子 CID，复用增强缓存和缩略图处理。

支持 metadata.image 的 ipfs://CID/album/logo.png 或 https://host/ipfs/CID/0。BSC 直接图片也支持 IPFS 子路径。按名字精确匹配最多四级普通 UnixFS 目录，不列目录、不猜文件、不访问引用里的主机。只保留所需目录块和文件，目录非递归固定，目标文件递归固定，注意 Kubo 容量。已有原图预热的外部候选策略会用于解析出的子 CID。

预热成功看 preheat 中 ok=true 且 image_via=unixfs_path。unixfs_early 仅指目录解析及写入阶段。可在同一 Kubo 仓库用 ipfs --offline cat /ipfs/CID/album/logo.png 复核。Kubo RPC 若有白名单须允许内部调用 cat、pin/add、block/stat、block/put 等，管理端口不得公开。回退时设置 ENGINE_UNIXFS_PATHS=0 并重建容器，已有固定内容不会自动解除。

## 旧变量速查

未列出的端口、日志和 AB 等设置保持原名。旧 ENABLE_GATEWAY 和 ENABLE_FEED 由 APP_MODE 统一替代。

|旧名或容器字段|新 .env 名称|
|---|---|
|IPFS_API|KUBO_API|
|IPFS_GATEWAY|KUBO_GATEWAY|
|IPFS_ALLOW_DOCKER0|KUBO_ALLOW_DOCKER0|
|IPFS_ACCELERATION_MODE|GATEWAY_MODE|
|PREHEAT_SOLANA / ENABLE_SOLANA|INTAKE_SOLANA_ENABLED|
|PREHEAT_PUMPDEV_WSS / PUMPPORTAL_WS|INTAKE_SOLANA_PUMPDEV_WSS_ENDPOINT|
|PREHEAT_SOLANA_WSS / SOLANA_WSS|INTAKE_SOLANA_LOGS_WSS_ENDPOINT|
|PREHEAT_SOLANA_GRPC_ENDPOINT / SOLANA_GRPC_ENDPOINT|INTAKE_SOLANA_GRPC_ENDPOINT|
|PREHEAT_SOLANA_GRPC_TOKEN / SOLANA_GRPC_TOKEN|INTAKE_SOLANA_GRPC_TOKEN|
|PREHEAT_BSC / ENABLE_BSC|INTAKE_BSC_ENABLED|
|PREHEAT_FLAP / ENABLE_FLAP|INTAKE_BSC_FLAP_ENABLED|
|PREHEAT_SHRINE / ENABLE_SHRINE|INTAKE_BSC_SHRINE_ENABLED|
|PREHEAT_FOURMEME / ENABLE_FOURMEME|INTAKE_BSC_FOURMEME_ENABLED|
|PREHEAT_BSC_NEWBLOCK / ENABLE_BSC_NEWBLOCK|INTAKE_BSC_NEWBLOCK_ENABLED|
|PREHEAT_BSC_NEWBLOCK_TARGET / BSC_NEWBLOCK_TARGET|INTAKE_BSC_NEWBLOCK_TARGET|
|PREHEAT_BSC_RPC / BSC_RPC|INTAKE_BSC_FLAP_RPC_ENDPOINT|
|PREHEAT_BSC_WSS / BSC_WSS|INTAKE_BSC_FLAP_WSS_ENDPOINT|
|BSC_FLAP_STALL_SECONDS|INTAKE_BSC_FLAP_STALL_SECONDS|
|PREHEAT_LOGO / LOGO_PREHEAT|ACQ_LOGO_PREWARM_ENABLED|
|LOGO_SIZE|GATEWAY_LOGO_SIZE|
|LOGO_QUALITY|GATEWAY_LOGO_QUALITY|
|ENABLE_PINATA|GATEWAY_PINATA_ENABLED|
|PINATA_HOST|GATEWAY_PINATA_HOST|
|PINATA_RPM|GATEWAY_PINATA_RPM|
|METADATA_DELAY_MS|GATEWAY_METADATA_DELAY_MS|
|LOGO_DELAY_MS|GATEWAY_LOGO_DELAY_MS|
|ACCELERATOR_PEERS|ENGINE_PEERS|
|ACCELERATOR_EXTRA_PEERS|ENGINE_EXTRA_PEERS|
|IMAGE_PREFETCH_MB|ENGINE_IMAGE_PREFETCH_MB|
|ENABLE_DAG_BATCH|ENGINE_DAG_BATCH|
|ENABLE_UNIXFS_PATHS|ENGINE_UNIXFS_PATHS|
|ENABLE_FILEBASE_FALLBACK|GATEWAY_FILEBASE_FALLBACK|
|PREHEAT_ADS / ENABLE_ADS|INTAKE_IPNI_ENABLED|
|PREHEAT_AD_IMAGES|ACQ_IPNI_IMAGE_WRITEBACK_ENABLED|
|PREHEAT_WANT_FEED / ENABLE_WANT_FEED|INTAKE_WANTFEED_ENABLED|
|ACCELERATOR_OBSERVE_PEERS|ENGINE_OBSERVE_PEERS|
|LOGO_PORT|LEGACY_LOGO_PORT|
|LOGO_METADATA|LEGACY_LOGO_METADATA|

## RC.6 定向下载与补块

默认定向 Bitswap 同时请求 Pinata V3 与 WN6。两条路径共用下载引擎和在途任务。只有地址已确认、实测能返回正确数据的 Peer 才适合加入 ENGINE_EXTRA_PEERS。香港实验中 WPtau 对 50 个历史 CID 返回 2 个，未扩大覆盖，因此不把 WPt 加入静态默认两源；R264 的 `ENGINE_DYNAMIC_PEERS` 是另一件事：平时只观察，命中 exact-want 后才按 CID 激活。HTTP Provider ID 和中继地址不能直接作为现有引擎的直连地址。

ENGINE_WARM_HTTP_RACE=1 是预热和 demand gateway 冷读的默认传输路径。Go 引擎在同一个下载任务内并发执行定向 Bitswap 与可校验 HTTP 候选：raw CID 直接按 hash 校验后写块；dag-pb 对发射台普通文件响应在本地重算 UnixFS DAG 并校验根 CID，常见 depth-1 CIDv1 raw-leaf 与 CIDv0 legacy DAG-PB leaf 会在下载过程中并行构造叶块；image/demand 冷读的 fallback 也先读普通文件响应本地 readd，失败或 layout 不匹配时顺序回退到 CAR 逐块校验，避免大对象在同一 fallback host 常态双请求；metadata fallback 则并发竞速普通文件 readd 与 ?format=car&dag-scope=all，因为单块 metadata 的重复 payload 很小且两条 gateway 路径存在部分独立的冷热尾部；发射台 upstream 失败不额外探测 CAR；多块 dag-pb 还会把各 transport 已 hash 校验且能从 verified root 证明 membership 的互补块合成完整 DAG，不再等待任一 single lane 收齐。/v1/tasks 只接受符号化 upstream（pump/flap），实际 URL 只来自 ENGINE_PUMP_GATEWAY、ENGINE_FLAP_GATEWAY 和 IPFS_FALLBACK_GATEWAYS，调用方不能传任意网关。confirmed/speculative 任务携带 upstream key 时只打对应发射台；demand 任务不知道链来源，会同时竞速 pump/flap 两个符号化 upstream；已配置公共 fallback 只在 GATEWAY_FILEBASE_FALLBACK=1 明确允许网关访问 Filebase 时参与 demand race；其他无 key 后台/speculative 任务只使用公共 fallback，不额外放大发射台请求。fetchd 只提交 CID/kind/source/priority/upstream key；Go PinManager 统一执行 pin/add、去重、写回后的补 pin 和后台重试，receipt 返回 pin_state/pin_pending。带 path 的根 CID 通过私有 /v1/pin 表达 pin intent。连接旧引擎或引擎不可用时才走 legacy Python race/pin。直接返回 direct miss 时不重复同一路径。field 默认只使用 Filebase 公共兜底；需要其他公共 gateway 时显式配置 IPFS_FALLBACK_GATEWAYS，同一值也传给 legacy Python race。

## 引擎指标

管理端口 GET /metrics/prometheus 返回 Prometheus 文本。GET /metrics 仍返回 JSON。两个接口都只用于回环查询。ipfs_accelerator_promotions_total 表示在途优先级提升，ipfs_accelerator_gateway_deliveries_total 可按 winner 和 flight 区分实际回包的来源和加入状态。copycat 容量看 ipfs_accelerator_copycat_entries 与 ipfs_accelerator_copycat_bytes（tier 为 hot、speculative、gateway）。pin 生命周期看 ipfs_accelerator_pin_events_total（start/ok/error/refresh/background_failed）。外部 HTTP 兜底看 ipfs_accelerator_fallback_triggered_total、fallback_won_total 与 fallback_results_total；内部 deadline 截止看 ipfs_accelerator_deadline_504_total，label 记录当时 flight、direct 和 pinata 状态。共享读取排队看 ipfs_accelerator_gateway_read_admissions_total、gateway_readers 与 gateway_read_queue_seconds；join/recent 是否真提前看 ipfs_accelerator_warm_joins_total 的 readiness，精确 warm_lead_ms 见 gateway_read 日志。同一端点还追加低基数 fetchd 指标：ipfs_fetchd_feed_events_total 按 chain/source 计有效输入事件，ipfs_fetchd_feed_connections_total 计连接或重连次数，ipfs_fetchd_preheat_total 按 chain/source/ok 计完成的预热尝试，另有 metadata parse cache、image 去重、本地命中和队列丢弃计数。site/地区不要写入实例 label，应由 Prometheus scrape target 或外部标签注入。

第一层端到端观测使用两组低基数指标，均不带 CID、token 或 URL label：ipfs_fetchd_intake_admissions_total 按 chain/source/kind/trust/reason 记录统一 admission 输入和结果，重复、限速、队列满和未声明形状分别看 duplicate_*、unbound_duplicate、unbound_rate_limited、unbound_no_ref、queue_full、undeclared_source_shape；ipfs_fetchd_intake_lag_ms_sum/count 按 basis=token/image/metadata 统计同一 token 或内容首次出现后，后续来源落后的总毫秒和次数。GET /metrics 的 intake.result_stats、lag_stats 暴露同一组 JSON 明细。

示例：source 首到覆盖看 sum by (source)(increase(ipfs_fetchd_intake_admissions_total{kind="token_event",reason="first"}[1h]))；平均落后毫秒看 sum by (source,basis)(increase(ipfs_fetchd_intake_lag_ms_sum[1h])) / sum by (source,basis)(increase(ipfs_fetchd_intake_lag_ms_count[1h]))；重复率用 duplicate_* / unbound_duplicate 与对应 source 总输入相除。lag 使用 fetchd 本机单调时钟比较 admission 可见先后，衡量对加速器实际可用的端到端提前量，不代表链上 blockTime；unbound 内容覆盖受短期 dedupe TTL 限制，适合比较同窗抢先/重复，不是永久唯一内容清单。

## 0.4 RC.2 高级开关

- ENGINE_PROVIDER_RACE 默认 1。预热和网关共享 Peer 排序。普通块先发两路，45 ms 未返回则补发其余，明确失败立即补位。默认两 Peer 时仍全发。设 0 恢复旧调度。
- ENGINE_PROVIDER_CANCEL 默认 1。winner 校验后，在本地最后一个 waiter 退出时向 loser 发送 best-effort Bitswap cancel，主要限制后续重复块尾流量，不能收回已经发出的字节。设 0 关闭。
- ENGINE_WARM_HTTP_RACE 默认 1。预热与 demand 冷读由 Go 引擎同时竞速 Bitswap 与 trustless HTTP。仅用于公开 CID；IPFS_FALLBACK_GATEWAYS 最多 4 个，显式留空可关闭公共兜底，ENGINE_PUMP_GATEWAY/ENGINE_FLAP_GATEWAY 只按符号化 upstream 使用。无 upstream key 的 demand 会同时竞速 pump/flap，以更多出口请求换取长尾速度；公共 fallback 仍服从 GATEWAY_FILEBASE_FALLBACK opt-out；其他无 key 任务不额外竞速发射台。设 0 仅保留 Bitswap。
- GATEWAY_PINATA_RAW 默认 0。设 1 并配置专属 Pinata 后，原始文件读取可在约 250 ms 启动 raw 单块竞速，与增强路径共用 RPM，可能产生费用。默认仅接受通过 CID 校验的单块内容，写回原始块。若出现额度耗尽或授权失败，其他路径保持可用。
- 预热任务从低到高依次为重试、候选、链上确认、用户请求。同一 CID 可以在途升级。原始 Gateway 的 winner=pinata 指专属原始块校验成功，增强路径可能是经过转换的图片。
- 给 ab 容器传入 -e AB_DECODE=1 可附加完整图片首帧解码检查，默认关闭。仅支持 JPEG/PNG/WebP/GIF，最多 1600 万像素。

- recent 表示复用之前的成功任务。copycat 热缓存默认 300 秒、512 条、64 MiB；speculative 低优先缓存默认 30 秒、128 条、16 MiB，均可分别配置。缓存按已写回块的字节数计量，单任务最多 4 MiB。不缓存失败或未写回任务；网关模式下也不缓存超出 GATEWAY_MAX_FILE_MB 解码文件预算的任务，preheat-only 模式按引擎 4 MiB 上限。热缓存被 confirmed/demand/链上重试命中后续期并移到最近使用位置，speculative 低优先缓存仍固定 TTL；低优先结果被非 speculative 命中会晋升热缓存。命中只复用 immutable 已验证内容，不改变原始 receipt，也不证明当前仍被 pin。该策略只覆盖 Go 引擎，不会取消独立 Kubo pin 或已在进行的竞速；无引擎/旧引擎兼容路径仍可能使用 fetchd 的 legacy HTTP 竞速。
- recent_http 表示复用经过验证的 Pinata 或 Filebase 原图，默认 300 秒、256 个文件、48 MiB。三层引擎/HTTP 内容预算合计默认不超过 128 MiB，不含服务开销。该命中只表示网关可读，不代表 Kubo 已写回或完成 pin。

### 可选的公告原图预热

在 INTAKE_IPNI_ENABLED=1 且预热模式有效时，ACQ_IPNI_IMAGE_WRITEBACK_ENABLED=1 允许公告探测器把单块 raw 图片直接写入本地 Kubo。默认值为 0。仍需按代币元数据里的精确 CID 读取，预热不建立代币和图片之间的绑定。

开启后，现有探测的 HTTP Range 上限从 4 KiB 增至 256 KiB，先读取 4 KiB，仅对 JPEG、PNG、WebP、GIF 文件头继续读取。不会为图片再向外部发第二次请求。网关可能提前发送更多数据。完整块的 SHA-256、首帧解码、1600 万像素限制和写回 CID 均须通过。跳过分块文件、目录和 SVG。使用独立的 12 项队列、1 个本地写入线程和 3 秒排队时限。未 pin，留存时间取决于 Kubo GC。该路径直接提交已取得的原始块，不走引擎取块任务。检查 advertisements 日志中的 direct_image_written、direct_image_bytes、direct_image_failed 等计数。written 只代表写回成功，不代表命中新币。关闭此开关并重建预热服务可恢复原探测策略。
