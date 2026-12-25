# memecoin-image-fetchd

独立的新发 memecoin 图片预热服务：监听 BSC / Solana / Robinhood Chain 的新币信号，尽快解析 metadata 和图片，把图片预热进本地 IPFS 节点。

当前没有 OSS/CDN 时，用户侧加速路径是：

```text
token/image CID 已提前 pin 到本地 Kubo
  -> 用户请求本地 IPFS gateway
  -> block 已在本地 repo，毫秒级返回
```

IPFS 不是 CDN；它解决的是**冷启动提前**和**本地热缓存**。生产环境仍建议在 gateway 前放 Nginx proxy cache 或未来接对象存储/CDN。

## 当前架构

产品主干按 **Intake → Acquisition → Serving/Retention** 三层 ownership 理解，见 [架构 ownership](../../docs/ARCHITECTURE.md)。fetchd 当前同时承担 Intake source adapter 和 Acquisition 编排控制：负责信号接入、统一 signal/admission 和 token/metadata/image 绑定；底层下载传输、验证写回和 gateway serving 不归它所有。

![memecoin-image-fetchd architecture](docs/architecture.svg)

可编辑 drawio 源文件：[`docs/architecture.drawio`](docs/architecture.drawio)。

核心链路：

1. BSC / Solana / Robinhood 信号进入各自的 source adapter，统一转成 Signal。发射台原生 WS 优先，链上事件和榜单轮询互补；同一 token 多路到达时只处理先到的那一路，后到的记录落后毫秒数（`/health` 的 `source_race`）。
2. Signal 进入统一 admission；admission 统一路由 image/metadata/CID 提前预热。CID prewarm 不等待 token 绑定；`confirmed` token 事件转成 Candidate 进入有界内存队列，worker 解析 metadata、校验图片并做失败重试；非 confirmed hint 先入 source+trust 令牌桶和短 TTL 内容去重，再 speculative prewarm，不入队、不占 token binding。
3. IPFS 两跳都预热：metadata CID → JSON 里的 `image` → 图片 CID。每一跳先发起本地 pin 意图，再把 CID/kind/source/priority 提交给 Go engine；engine 统一执行 Bitswap 与可校验 HTTP 竞速并写回 Kubo，见下方「IPFS 预热流程」。
4. 普通 HTTPS 图片下载校验后 `ipfs add --pin`，生成本地 CID。
5. SQLite 记录 dedupe、token→CID、counters 和处理结果。
6. 消费方通过 fetchd `:8711` 查 token→CID；真实图片流量走外部 Kubo gateway，命中已预热 block。

Python 控制面按职责拆分，`fetchd.py` 只保留兼容入口和导出：

| 模块 | 职责 |
|---|---|
| `fetchd_core.py` | SourceSpec/Signal/Candidate 类型、CID/multihash/CAR 校验、链上事件编码 |
| `fetchd_transport.py` | HTTP race、Unix socket、Kubo RPC、verified writeback、legacy pin 原语 |
| `fetchd_store.py` | SQLite 状态、跨源去重、unbound 限速/短期去重、唯一 admission 入队边界 |
| `fetchd_ingest.py` | launchpad/链上/polling/本地 NDJSON signal source adapters、SourceSpec 声明和 source race 描述 |
| `fetchd_processor.py` | token 绑定、metadata→image 编排、重试、预热 worker |
| `fetchd_control.py` | CLI、运行 wiring、health/metrics、进程入口 |

## IPFS 预热流程

对每个无 path 的 CID（metadata 和图片都一样）：

1. Python 控制面把 `DownloadTask` 提交给 Go engine。engine 在任务受理时表达 pin intent：PinManager 后台 `pin/add`、按 CID 跨任务/重试去重；这条 pin 通道仍可作为慢速 rescue，但不归 Python 管理。
2. engine 在同一个任务内并发执行定向 Bitswap 和**可校验 HTTP candidates**，第一个完整通过校验的结果写进 Kubo：

   | CID 类型 | 请求 | 校验 | 写入 |
   |---|---|---|---|
   | raw（`bafkrei…`） | 任意 gateway 原文件 | sha256 等于 CID digest | `block/put` |
   | dag-pb（`Qm…` / `bafybei…`），上游专用 gateway | 原文件 | 按 CIDv0 / CIDv1+raw-leaves 参数 `add --only-hash` 重算，必须等于原 CID | `add` |
   | dag-pb，fallback gateway | `?format=car&dag-scope=all` | CAR 每个块 hash 校验，且目标 DAG 的链接块完整 | 逐块 `block/put` |

   `/v1/tasks` 不接收任意 gateway URL；fetchd 只能传符号化 `upstream`（`pump`/`flap`），实际地址由 engine 环境变量配置。引擎不可用或版本过旧时，fetchd 保留 legacy Python race 作为兼容路径；新 engine 已返回 direct miss 时不再重复同一竞速。
3. 字节进了本地 blockstore 后即可读取；worker 不再等待 pin 收尾。Go PinManager 先给原 pin 100 ms，仍未完成则补一个能直接看到本地块的新 pin，并做两次短重试；`/v1/tasks`/`/v1/warm` receipt 带 `pin_state` 与 `pin_pending`。
4. 带 path 的根 CID 由 fetchd 通过 `/v1/pin` 表达 pin intent 并等待结果；非 IPFS 原图的 `ipfs add` 仍由 Python 执行，因为原始字节由 Python 获取。只有旧 engine/无 engine 兼容路径才使用 legacy Python pin。
5. 上游都没有可校验字节时（多见于刚发射，内容还没传播），engine pin 会在后台继续；legacy 路径只给 bitswap `PIN_RESCUE_WAIT` 秒，然后按 `RETRY_FAST`（默认 0.5/1/2/4/8 秒）短重试，再回到 `RETRY_MAX × RETRY_DELAY`。
6. tokens 表同时记录 `meta_cid`、`meta_status`、图片 `cid` 和 `ready_ms`（收到信号到图片已验证可读；pin 可能仍后台收尾）。

上游内容不需要信任：所有写入 Kubo 的字节都按 CID 校验过。pump.fun/Flap 事件分别使用 `pump.mypinata.cloud`/`flap.mypinata.cloud` 作为额外竞速上游；它们只提供候选字节，不因发射台域名而跳过校验。带 path 的引用（`CID/xx.png`）和非 IPFS URL 保持旧逻辑。

## 外部 Kubo 与持久化调优

本项目只部署加速器 `fetchd`；Kubo 是线上独立实例，fetchd 通过 `.env` 里的 `IPFS_API`（RPC，pin/import 用）和 `IPFS_GATEWAY` 连接。用户图片流量直接打 Kubo gateway，不经过 fetchd。

调优参数写进 Kubo repo 的 `config`，持久化，重启 daemon 生效（幂等，可重复执行）：

```bash
# 宿主机直接跑 kubo
IPFS_PATH=/path/to/ipfs-repo sh deploy/production/scripts/kubo-tune.sh
# kubo 跑在容器里
docker exec -i <kubo-container> sh < deploy/production/scripts/kubo-tune.sh
# 然后重启 kubo daemon
```

脚本内容（[`deploy/production/scripts/kubo-tune.sh`](../../deploy/production/scripts/kubo-tune.sh)），已在 Kubo v0.43.2 上验证：

```bash
ipfs config --json Routing.AcceleratedDHTClient true
ipfs config --json Internal.Bitswap.ProviderSearchDelay '"0s"'
ipfs config --json Datastore.BloomFilterSize 134217728
ipfs config --json Datastore.BlockKeyCacheSize 1048576
ipfs config --json Swarm.ConnMgr '{"Type":"basic","LowWater":600,"HighWater":2000,"GracePeriod":"20s"}'
ipfs config --json Gateway.RetrievalTimeout '"10s"'
```

| 配置 | 值 | 理由 |
|---|---|---|
| `Routing.AcceleratedDHTClient` | `true` | provider discovery 是冷启动大头，加速 DHT 查询 |
| `Internal.Bitswap.ProviderSearchDelay` | `0s`（默认 1s） | 邻居没有时立即查 provider，未命中少等 1 秒 |
| `Datastore.BloomFilterSize` | `134217728`（128MiB） | "本地肯定没有"的判断走内存 |
| `Datastore.BlockKeyCacheSize` | `1048576`（默认 65536，约 200MB 内存） | 热 CID 的存在性/大小走内存，少一次 flatfs `stat` |
| `Swarm.ConnMgr` | `2000/600` | 避免连接被剪后反复重连 |
| `Gateway.RetrievalTimeout` | `10s`（默认 30s） | 找不到内容的请求尽早 504，不长时间占住连接 |

`Gateway.MaxConcurrentRequests` 默认 4096，超限返回 429；没看到 429 就不用调。bitswap worker 数（`Internal.Bitswap.*WorkerCount`）影响的是给其他 peer 供块，不是本机 gateway 读，按官方文档看 `ipfs_bitswap_pending_tasks` 持续堆积再调。

## 用户访问 QPS 上升后变慢

本机压测（8 核，Kubo v0.43.2，开环固定速率，随机取已预热图片）：

| 条件 | 20 QPS | 35 QPS | 45 QPS | 55 QPS | 100 / 300 QPS |
|---|---|---|---|---|---|
| 不限带宽，平均 / p50 | — | — | 9 / 3 ms | — | 3 / 2–3 ms |
| Kubo 出口限 50Mbps，平均 / p50 | 70 / 7 ms | 849 / 218 ms | 1696 / 561 ms | 4557 / 1358 ms | — |

结论：本地命中时 Kubo 自身 300 QPS 仍是个位数毫秒，**拐点来自出口带宽**。图片平均约 135KiB（p90 约 300KiB，p99 约 1.8MiB），2700 次/分钟 = 45 QPS ≈ 50Mbps 平均出口，峰值更高；带宽打满后请求排队，耗时随 QPS 非线性上涨。这和线上"超过 2700/分钟，平均 500ms → 3s+"的现象一致。另外平均 500ms 远高于本地命中的几毫秒，说明还有一部分请求是未命中（要去网络找 provider）或网络 RTT 本身较高。

线上确认方法（在 Kubo 机器上，高峰期跑）：

```bash
sar -n DEV 1 10                      # 出口 txkB/s 是否贴着带宽上限
ipfs stats bw --interval 1s          # Kubo 自身收发速率
curl -s http://127.0.0.1:5001/debug/metrics/prometheus | grep -E '^ipfs_bitswap_(pending|active)'
# 抽样一个慢请求的 CID，确认是本地命中还是未命中
ipfs block stat --offline <cid>      # 报错 = 本地没有，会走网络
```

优化方向（参数解决不了带宽）：

1. **加出口带宽或多台 gateway 分摊**：最直接。
2. **减少每次请求的字节**：前端列表用缩略图（256px WebP 通常是原图的几分之一到十分之一），原图只在详情页加载。
3. **让客户端/边缘不重复拉**：Kubo 对 `/ipfs/<cid>` 返回 `Cache-Control: public, max-age=29030400, immutable`，确认前面的反向代理没有把它覆盖掉。
4. **压低未命中**：fetchd 预热覆盖越全，走网络的请求越少；上面的 `ProviderSearchDelay`、`RetrievalTimeout` 只改善未命中那部分。

## 启动方式

`services/fetchd` 不再单独发布 Python-only Compose。生产部署使用仓库根目录的统一加速器 Compose；它由 `start.py` 在同一个容器内启动 Go engine 和 Python 控制面。部署、模式和配置见 [`deploy/production/README.md`](../../deploy/production/README.md)。

源码环境查看状态：

```bash
curl http://127.0.0.1:8711/health | jq
curl http://127.0.0.1:8711/images?limit=20 | jq
```

日志里应该持续看到三类行：新币 `candidate`、处理结果 `image ok/failed`、周期 `heartbeat`。如果长时间一行都没有，说明容器/进程异常，不是“没有新币”。

示例：

```text
2026-12-10 09:10:18 INFO fetchd bsc ws subscribed
2026-12-10 09:10:30 INFO fetchd candidate source=bsc-flap chain=bsc token=0xbd0e... symbol=羴羴 image=empty metadata=cid:bafkreidievn
2026-12-10 09:10:30 INFO fetchd image ok chain=bsc token=0xbd0e... symbol=羴羴 cid=bafkreidhcef bytes=248210 ms=155 source=shrine-bnb meta_cid=bafkreidievn meta=raw/upstream/120ms image=raw/upstream/90ms pin_ms=4 ready_ms=215 attempt=0
2026-12-10 09:11:17 INFO fetchd heartbeat queue=0 candidates=143 images_ok=73 images_failed=0 retries=0 errors=0
```


## 服务组成

| 组件 | 作用 | 默认地址 |
|---|---|---|
| Go `acceleratord` | Acquisition 任务编排、Bitswap/HTTP 竞速、验证写回；Serving/Retention 的 gateway 与 pin 机制 | 私有 Unix socket，按需开放只读网关 |
| Python `fetchd` 控制面 | Intake 新币/DA 监听；Acquisition 编排侧的 metadata 解析、token 绑定、重试、查询 API | `http://127.0.0.1:8711` |
| 外部 Kubo | 权威 blockstore、pin 持久化和默认图片 Gateway | 由部署方提供 |

Kubo 不在加速器 Compose 里。加速器容器需要能访问 Kubo 的 RPC（默认 `5001`）和 gateway（默认 `8080`）。Kubo RPC 等同管理员权限，不要暴露到公网。

## 数据源策略

| 链 | 优先路径 | 兜底路径 |
|---|---|---|
| BSC | `SHRINE_BNB_WS` 发射台 launch 流（Flap，免 key，事件自带 metadata CID）+ `INTAKE_BSC_FLAP_WSS_ENDPOINT` 订阅 Flap Portal `TokenCreated`，两路按 token 去重 | `INTAKE_BSC_FLAP_RPC_ENDPOINT` HTTP 轮询；Four.meme API 可开关 |
| Solana | `INTAKE_SOLANA_PUMPDEV_WSS_ENDPOINT` 订阅 new token（PumpPortal/PumpDev 兼容格式）；`INTAKE_SOLANA_LOGS_WSS_ENDPOINT` 用标准 Solana `logsSubscribe` 按 pump.fun mint-authority PDA 过滤 processed 创建日志；可选 `INTAKE_SOLANA_GRPC_ENDPOINT` 用 Yellowstone/LaserStream gRPC 双订阅竞速 | Chord `/v1/chains/solana/tokens?sort=new` 轮询 |
| Robinhood Chain | 暂无带 metadata 的实时流 | Chord `/v1/rh/tokens` 轮询，默认只取 `meme` tag |

调研过但没接入的发射台流：pump.fun 前端 NATS（`prod-v2.nats.realtime.pump.fun`）能鉴权但 `newCoinCreated.prod` 已无消息；pump.fun Socket.IO 返回 404/530；Shrine 的 Four.meme 事件和 Robinhood 事件不带 IPFS metadata（Four.meme 图片是 HTTPS）。

图片处理规则：

1. 如果 metadata/image 已经是 IPFS 引用：按上面的「IPFS 预热流程」校验后写入 Kubo 并 pin 原 CID。
2. 如果图片是普通 HTTPS URL：下载校验后用 `ipfs add --pin` 生成你们自己的 CID。
3. 同一 CID 去重；普通 URL 用 URL hash 去重。
4. 记录 token → CID 映射，消费方可以查询 `/tokens/<chain>/<token>`。

## 环境变量

`.env.example` 里都有。关键项：

| 变量 | 默认 | 说明 |
|---|---|---|
| `INTAKE_BSC_FLAP_RPC_ENDPOINT` | `https://bsc-rpc.publicnode.com` | BSC HTTP RPC；未配置 WSS 时使用 |
| `INTAKE_BSC_FLAP_WSS_ENDPOINT` | 空 | BSC WebSocket RPC；配置后优先于 HTTP polling |
| `INTAKE_SOLANA_PUMPDEV_WSS_ENDPOINT` | 空 | Solana PumpPortal/PumpDev 兼容 WS，逗号分隔多源；配置后启用实时订阅 |
| `INTAKE_SOLANA_LOGS_WSS_ENDPOINT` | 空 | 标准 Solana JSON-RPC WS，逗号分隔多源；按 pump.fun mint-authority PDA 过滤 processed `logsSubscribe`，不是 pending/mempool 订阅 |
| `INTAKE_SOLANA_GRPC_ENDPOINT` / `INTAKE_SOLANA_GRPC_TOKEN` | 空 / 空 | 可选 Yellowstone/LaserStream gRPC，逗号分隔多 endpoint；服务端按 pump program + mint-authority PDA 过滤 create/create_v2，token 通过 `x-token` 发送，不写进 endpoint |
| `CHORD_BASE_URL` | `https://api.getchord.xyz` | Solana/Robinhood 轮询兜底源 |
| `ROBINHOOD_TAGS` | `meme` | Robinhood token tag 过滤，逗号分隔；设空表示不过滤 |
| `INTAKE_BSC_ENABLED` / `INTAKE_SOLANA_ENABLED` / `ENABLE_ROBINHOOD` | `1` | 数据源总开关 |
| `INTAKE_BSC_FOURMEME_ENABLED` | `0` | Four.meme API 默认关闭：直连可能遇到 Cloudflare/地域 403 |
| `INTAKE_BSC_NEWBLOCK_ENABLED` / `INTAKE_BSC_NEWBLOCK_TARGET` | `0` / 空 | 可选 BSC NewBlock sidecar；target 为纯同步 gateway 的 enode，calldata 只产生 speculative signal |
| `SOLANA_CHORD_POLL` | `1` | 即使配置了 Solana WS，也保留 Chord 补偿轮询 |
| `WORKERS` | `4` | 并发取图 worker 数 |
| `QUEUE_SIZE` | `500` | 内存队列长度，满了丢弃并计数 |
| `INTAKE_UNBOUND_DEDUPE_SECONDS` / `INTAKE_UNBOUND_DEDUPE_ENTRIES` | `60` / `10000` | 非 confirmed CID/image/metadata 提示的短期内容去重窗口和容量；秒数 0 关闭 |
| `INTAKE_UNBOUND_RATE_PER_SEC` / `INTAKE_UNBOUND_BURST` | `8` / `16` | 每个 source+trust 的未绑定预热令牌桶速率与突发；速率 0 关闭限速 |
| `SHRINE_BNB_WS` | Shrine BNB launch WS（`protocols=FLAP`） | 发射台原生流，设空关闭 |
| `RETRY_FAST` | `0.5,1,2,4,8` | IPFS 内容未就绪时的短重试间隔秒数 |
| `RETRY_MAX` / `RETRY_DELAY` | `2` / `15` | 短重试用完后的重试次数与基础秒数 |
| `META_TIMEOUT` | `5` | metadata 单轮 race 超时秒数 |
| `PIN_RESCUE_WAIT` | `3` | 上游无可校验字节时等 bitswap 的秒数 |
| `LOG_LEVEL` | `INFO` | 日志级别 |
| `LOG_HEARTBEAT_INTERVAL` | `60` | 无新币时也输出 heartbeat 的间隔秒数 |
| `FETCH_TIMEOUT` / `RACE_TIMEOUT` | `20` / `25` | 单源/并发 race 超时秒数 |
| `IPFS_FALLBACK_GATEWAYS` | `https://ipfs.filebase.io,https://gateway.pinata.cloud` | 可校验拉取用的 gateway，需支持 `?format=car`，逗号分隔 |
| `IPFS_API` | 必填 | 外部 Kubo RPC，例 `http://host.docker.internal:5001` |
| `IPFS_GATEWAY` | 必填 | 外部 Kubo gateway，fetchd 自检用 |
| `PUBLIC_GATEWAY` | `http://127.0.0.1:8080` | `/tokens` API 返回 `gateway_url` 时使用 |

## 查询 API

### 健康与指标

```bash
curl http://127.0.0.1:8711/health
```

返回 counters、队列长度、启用/正在运行的数据源、最近错误，以及：

- `latency`：`meta_ms` / `image_ms` / `pin_ms` / `ready_ms` 按链的 p50/p90/p99，`ready_ms.source.*` 按来源，`event_lag_ms.source.*` 是链上时间戳到收到信号的延迟；
- `source_race`：每个来源首到 token 的次数、作为重复到达的次数和平均落后毫秒；
- counters 里的 `ipfs_import_raw/car/readd/bitswap` 是每种写入方式的次数，`pin_background/refresh/failed` 是后台 pin 收尾计数，`meta_pin_ok/failed` 是 metadata 获取结果。

### 最近图片

```bash
curl 'http://127.0.0.1:8711/images?limit=50'
```

### 按 token 查 CID

```bash
curl http://127.0.0.1:8711/tokens/solana/<mint>
curl http://127.0.0.1:8711/tokens/bsc/<token-address>
curl http://127.0.0.1:8711/tokens/robinhood/<token-or-id>
```

命中时示例：

```json
{
  "token_key": "solana:...",
  "symbol": "ABC",
  "cid": "bafy...",
  "status": "ok",
  "gateway_url": "http://127.0.0.1:8080/ipfs/bafy..."
}
```

消费方应优先使用 `gateway_url`，不要再去原站/CDN 拉图。

## 本地开发

```bash
python3 -m py_compile src/fetchd.py
uvx ruff check src tests
uv run --no-project --with pytest --with websockets==15.0.1 python -m pytest -q tests
```

## 安全说明

- 对普通 HTTPS metadata/image URL 做了基础 SSRF 防护：拒绝私网、环回、链路本地、组播等地址，并校验重定向目标。
- 这不是完整出口隔离。生产环境仍建议给 `fetchd` 配 egress firewall/proxy，只允许必要的公网 80/443 与 Kubo RPC 地址。
- SVG 当前按图片放行；如果前端会直接内联渲染 SVG，消费侧应改用 `<img>` 或做额外 sanitization。

## 当前边界

- Four.meme 公开 API 可能被 Cloudflare 或地域策略拦截，所以默认关闭。
- Robinhood Chain 目前依赖 Chord 榜单轮询；如果后续有链上 contract/event 或官方 API，应新增独立 adapter。
- Kubo 默认没有跨节点集群协调。多台机器部署时，每台 fetchd 只会 pin 到本机 Kubo；要统一 pin 调度需要 IPFS Cluster 或在每台节点各跑一套。
- 当前没有自动 TTL/eviction：pin 会持续增长，生产部署需要按磁盘容量补 retention 策略或定时清理。

## 可选图片旁路（R63 实验）

从项目根目录执行，指定实验 Kubo 在回环地址上的实际 gateway 和专用 SQLite 路径。该入口不启动原有服务，不开放端口，不负责长期 pin。

    .venv/bin/python services/fetchd/src/race_pipe.py --gateway "$LAB_GATEWAY" --state "$LAB_RACE_DB"

每行输入一个 JSON 对象。meta 表示需要解析的 metadata 根，image 表示可选图片根提示。仅给 image 时只做预取，后续 meta 请求可以复用它。也可在 metadata 进行中另发一行提示。回复按 seq（输入行号，从 1 开始）关联，可能乱序。成功返回 image、sha256、path、flight 和 ms，应用通过本地 gateway 的 /ipfs/ 加图片根获取内容。进程内调用 ImageRace.resolve 可直接获得字节。busy 或超时时由调用方保留原按需流程。输入仅限可信本机调用方。

已验证索引使用完整 metadata 根为键，命中后仍读图并核对摘要。未知根必须先由本地 Kubo 的 metadata 确认图片根。推测任务以 CID 合并，最多并行 2 个，完成缓存最多 8 个、3 秒，按需执行池独立。客户端等待预算 10 秒，底层同步请求可能在超时后继续。依赖受信的本地 Kubo 校验 DAG，原始块另验摘要。只支持无子路径的 IPFS 根。不验证链上 mint 到 metadata 的归属，调用方要从独立事件提供 metadata 根。不要把任意来源的映射写入专用数据库。
