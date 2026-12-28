# 第一阶段 Intake 能力手册

状态：`v0.4.0-rc.8`。本文描述当前主干；该候选版包含 Solana mint-authority 过滤修正、可选 gRPC intake、`INTAKE_*` / `ACQ_*` 环境变量硬切、IPNI checkpoint/深回补、Bitswap wantsniff reciprocity，以及 wantsniff 稳定身份、主动重试、dag-pb 分类和 429/冷分区限流修复。第一阶段的目标是把尽可能多的 CID/创建信号尽早收口到统一 `Signal`、admission 和观测面；下载、组装、gateway 与 pin 生命周期仍归第二、第三层。

配置命名按层拆分：第一层 source 和 admission 使用 `INTAKE_*`，第二层产品级预热/写回开关使用 `ACQ_*`；旧 `PREHEAT_*` 不再读取。`ENGINE_*` 仍保留给底层 transport、peer、cache 和高级调优实现细节。

## 支持的 CID 和信号形态

输入引用可以是裸 CID、`ipfs://CID[/path]`、或网关 URL 中的 `/ipfs/CID[/path]`。普通 HTTP(S) 图片或 metadata URL 不会被当作 IPFS CID 收集；非 IPFS 内容不是当前核心目标。下载/网关层当前只接受 raw 或 DAG-PB、sha2-256、32 字节 digest 的 CID root；其他 codec/hash 即使能作为信号出现，也不会进入当前快速下载路径。

统一 `Signal` 当前有四类：

| kind | 含义 | 能否绑定 token | 下游处理 |
|---|---|---:|---|
| `token_event` | 创建/上线事件，通常携带 mint/token、metadata 引用和可选 image 引用 | 仅 `trust=confirmed` 可以 | 绑定 token，进入持久处理队列；metadata/image 同时走统一预热 |
| `metadata` | 已知或推测的 metadata CID | 否 | speculative/hint 时可立即预热；不得建立 ownership |
| `image` | 已知或推测的图片 CID | 否 | speculative/hint 时可立即预热；不得建立 ownership |
| `unknown` | exact CID，但还不知道是 metadata、image 还是其他内容 | 否 | 按 image 预算下载；若验证后实际是 metadata，可继续发现其中的 image CID |

`trust` 是产品准入语义，不等同于链最终性：

- `confirmed`：允许建立 token ownership 的发射台/链上证据。Solana 为速度使用 processed 级证据，不代表 finalized。
- `speculative`：可以提前预热，但不能绑定 token。
- `hint`：需求或可用性提示，不证明内容归属，也不证明对端持有内容。

## 当前 source 矩阵

“默认”按 production `services/field` / Compose 装配判断，不按 fetchd standalone argparse 默认值判断。日常 `.env.example` 只放常用项，并附有高级 Intake source 索引；NewBlock、wantfeed、IPNI、Shrine、Four.meme 和 admission 高级开关的完整示例在 `.env.advanced.example`。

### Solana

| source | 默认 | 配置 | 输出 / trust | token 绑定 | 说明 |
|---|---|---|---|---:|---|
| PumpDev/PumpPortal 兼容 WSS | 开 | `INTAKE_SOLANA_PUMPDEV_WSS_ENDPOINT`，默认 `wss://pumpdev.io/ws` | `token_event/confirmed` | 是 | 当前默认主路径；可英文逗号配置多个兼容端点，按 token 竞速去重 |
| 标准 Solana `logsSubscribe` WSS | 关 | `INTAKE_SOLANA_LOGS_WSS_ENDPOINT` | `token_event/confirmed` | 是 | 按 pump.fun mint-authority PDA 过滤 create/create_v2 processed logs；可填 Helius LaserStream WSS |
| Yellowstone/LaserStream gRPC | 关 | `INTAKE_SOLANA_GRPC_ENDPOINT` + `INTAKE_SOLANA_GRPC_TOKEN` | `token_event/confirmed` | 是 | 服务端按 pump program + mint-authority PDA 过滤，和 WSS 双订阅竞速；endpoint 由 env 显式配置，不做地域自动选择 |
| Helius `preprocessedSubscribe` WSS | 关 | `INTAKE_SOLANA_PREPROCESSED_WSS_ENDPOINT` | `metadata/speculative` | 否 | 付费 pre-execution wire-transaction 源；只提前预热 metadata，token ownership 仍等 confirmed source |

### BSC

| source | 默认 | 配置 | 输出 / trust | token 绑定 | 说明 |
|---|---|---|---|---:|---|
| Flap `TokenCreated` WSS logs | 开 | `INTAKE_BSC_FLAP_WSS_ENDPOINT`，默认 publicnode + drpc | `token_event/confirmed` | 是 | 当前 BSC 权威主路径；多 WSS 并行，按 token 竞速去重 |
| Flap RPC polling | 兜底 | 显式留空 `INTAKE_BSC_FLAP_WSS_ENDPOINT` 时使用 `INTAKE_BSC_FLAP_RPC_ENDPOINT` | `token_event/confirmed` | 是 | 慢于 WSS，只作无 WSS 场景的兼容路径 |
| Shrine BNB launch WSS | 关，实验 | `INTAKE_BSC_SHRINE_ENABLED=1` | IPFS metadata 时 `token_event/confirmed`；仅图片时 `image/hint` | 仅 IPFS metadata | 发射台冗余源；image-only 不绑定 token；当前使用内置固定 WSS 地址，尚无 canonical endpoint 变量 |
| Four.meme 公共轮询 | 关，实验 | `INTAKE_BSC_FOURMEME_ENABLED=1` | `token_event/confirmed` | 是 | 很多结果是 HTTPS 图片而非 IPFS CID；可用性受地域/Cloudflare 影响；当前公开 API 地址和 15 秒间隔固定 |
| BSC NewBlock calldata | 关 | `INTAKE_BSC_NEWBLOCK_ENABLED=1` + `INTAKE_BSC_NEWBLOCK_TARGET` | `metadata` 或 `unknown` / `speculative` | 否 | 标准 eth/68 NewBlock consumer + Flap/FourMeme/GraFun decoder；需要可信 fast peer/bsc-gateway，不下载、不 pin、不绑定 |

### 授权上传侧 / 创建流程 hints

| source | 默认 | 配置 | 输出 / trust | token 绑定 | 说明 |
|---|---|---|---|---:|---|
| upload/creation-flow NDJSON hints | 关 | `INTAKE_UPLOAD_HINT_ENABLED=1`；可选 `INTAKE_UPLOAD_HINT_ENDPOINT`，默认 `http://127.0.0.1:16062/events` | `metadata` 或 `image` / `speculative` 或 `hint` | 否 | 只消费无凭据 loopback HTTP NDJSON；外部授权 webhook、Pinata/Launchpad 回调 receiver 或创建流程插件负责认证、验签和限流。该通道用于交易广播前预热内容，绝不能替代 confirmed source 绑定 token |

NDJSON 每行是一个统一 `Signal`。producer 应把 `source` 设为 `upload-hint`；省略时也按 `upload-hint` 处理。`kind=metadata` 时 `cid`/`metadata_ref` 是已上传 metadata CID，可同时携带 `image_ref`；`kind=image` 时 `cid`/`image_ref` 是图片 CID。`trust=speculative` 表示插件已经看到较可靠的上传/创建证据，`hint` 表示更弱的需求或可用性提示；两种都不会进入 token ownership 或持久处理队列。示例：

```json
{"type":"signal","source":"upload-hint","chain":"solana","kind":"metadata","trust":"speculative","cid":"bafy...","metadata_ref":"ipfs://bafy...","image_ref":"ipfs://bafy...","key":"upload-request-id"}
```

非 `signal` 行会被忽略，producer 可用 `{"type":"heartbeat"}` 防止 30 秒读超时。外部 receiver 必须自己完成认证/验签；loopback 只表示 transport 边界，不表示 webhook 内容可信。所有引用仍经过统一 unbound admission 的短 TTL 去重和 source+trust 令牌桶。

### IPFS/DA 与网络需求信号

| source | 默认 | 配置 | 输出 / trust | token 绑定 | 说明 |
|---|---|---|---|---:|---|
| 固定公共 Pinata advertisement 扫描 | full/preheat 默认开 | `INTAKE_IPNI_ENABLED=1`；高级调优 `INTAKE_IPNI_BACKFILL_ADS`、`INTAKE_IPNI_PROBE_WORKERS`、`INTAKE_IPNI_PROBE_RATE_PER_SEC`、`INTAKE_IPNI_PROBE_QUEUE_ENTRIES`、`INTAKE_IPNI_ENTRY_CACHE_ENTRIES`、`INTAKE_IPNI_BITSWAP_FALLBACK_ENABLED`、`INTAKE_IPNI_CHECKPOINT_FILE` | `metadata` 或 `image` / `speculative` | 否 | 不是通用 IPNI endpoint 配置；当前固定跟随公共 Pinata `/head` ad chain，启动有界回补（默认 400 条广告，checkpoint 断点续扫）并把首次见到的 sha2-256 entries fresh-first 全量排队探测；只做有界分类/验证，429 冷却，HTTP 404 可经预连 Pinata Bitswap 兜底；已验证单块 metadata 写回是显式过渡优化；未完整验证的 raw/DAG-PB 图片 magic prefix 也只作为 unbound speculative image candidate 预热，不能绑定 token；R272 实测少数事件可分钟级提前发现 image CID，但噪声/队列成本高 |
| Bitswap wantfeed | 关，小范围实验 | `INTAKE_WANTFEED_ENABLED=1`；可选 `ENGINE_OBSERVE_PEERS` / `ENGINE_DYNAMIC_PEERS` | `unknown/hint` | 否 | 读取入站非 cancel want-block/want-have 的 exact CID；只观察，不响应 want、不 push、不证明对端持有 |

`ENGINE_PEERS` / `ENGINE_EXTRA_PEERS` 是取块 peer，不是第一层 CID 发现源；Pinata/Filebase gateway 是下载 fallback，也不是第一层 source。

### 旧版 standalone adapters（不计入 production source 矩阵）

fetchd standalone 仍保留 Solana Chord 轮询和 Robinhood Chord 轮询 adapter，但 production field 显式传入 `--no-solana-chord-poll` 与 `--no-enable-robinhood`，也没有 canonical `.env` opt-in。它们主要用于旧兜底/研究，不应视为当前生产 Intake 能力；如未来重新启用，应先补明确的 `INTAKE_*` 配置、证据和测试。

## admission、竞速和安全阀

admission 是 Intake 与 Acquisition 之间的统一边界，不属于任何私有 source。所有 source 必须注册 `SourceSpec`，只能发送声明过的 kind/trust 组合；未声明形状会被拒绝并计数。confirmed token event 按 `chain:token` 竞速：第一路建立 ownership 和持久处理队列，后续来源只记录重复和落后时间；失败 token 可由其他来源接管。

非 confirmed 输入不进入 token ownership 或持久处理队列，但其中的 CID 引用可以立即 speculative prewarm。metadata root 验证写入后会本地解析 `image` 字段，并把 image CID 继续交给同一个有界 direct warm；这只是内容预热和 immutable metadata→image 缓存，不建立 mint/token 绑定。为避免开放输入放大垃圾流量，未绑定引用统一经过：

- 短 TTL 内容去重：默认 60 秒、最多 10000 个 key；
- source+trust 令牌桶：默认 8 个/秒、burst 16；
- 低基数 admission 指标，不使用 CID、mint 或完整 URL 作 label。

可调参数：`INTAKE_UNBOUND_DEDUPE_SECONDS`、`INTAKE_UNBOUND_DEDUPE_ENTRIES`、`INTAKE_UNBOUND_RATE_PER_SEC`、`INTAKE_UNBOUND_BURST`。

## 当前收集能力结论

- Solana 不应依赖单一源。[R256](https://github.com/r4ym0n/ipfs-accelerator/pull/59) 实测中，过滤后的 Helius `logsSubscribe` 覆盖 422/422 个 IPFS 创建事件，PumpDev 421/422；Helius logs 比 PumpDev 早 P50 约 61 ms，比公共 Solana logs 早 P50 约 294 ms。
- gRPC 是 region-sensitive fast path，不是天然更快。[R257](https://github.com/r4ym0n/ipfs-accelerator/pull/60) 中 nearest-region LAX 对照 127/127 全部先于 PumpDev，P50 约快 48 ms；跨区 TYO 反而 P50 约慢 27 ms。因此生产用 env 配最近 endpoint，并与 WSS 竞速。
- Helius `preprocessedSubscribe` 是当前实测最早的链侧 source。[R275](rounds/R275.md) 同窗覆盖 confirmed/processed reference 414/430（96.28%），对 PumpDev 408/408 更早但 P50 只有 61.575 ms；即使假设 metadata 获取零耗时，首次使用 image CID 领先 PumpDev 500ms 也只有 1/307。公共 Solana `logsSubscribe` 比 PumpDev 慢 P50 约 1.2 秒，不能与 PumpDev 混作 baseline。
- BSC 的权威路径仍是 confirmed WSS logs。[R255](https://github.com/r4ym0n/ipfs-accelerator/pull/41) 中 fast NewBlock/calldata 只有几十毫秒级 P50 提前量，适合作为 speculative 增强；mempool calldata 虽有更大提前量但覆盖不完整、成本高，未接入生产默认路径。
- 固定公共 Pinata advertisement 扫描能发现部分 pre-chain CID/image CID，R247/R248 首次使用 metadata 的事件前完整图片命中约 15–17%，但覆盖不完整、噪声 probe 成本高，适合低优先级 speculative prefill，不是主触发源，也不是通用 IPNI 接入。
- wantfeed 是高精度需求信号，但只代表有人想要 CID；覆盖取决于连接 peer，不应用作权威创建发现。

这些数字是特定 VM、时间段和 endpoint 的测量，不是覆盖率 SLA。生产判断应看 `ipfs_fetchd_intake_admissions_total` 的 source 覆盖、重复、限速、拒绝原因，以及 `ipfs_fetchd_intake_lag_ms_sum/count` 的相对提前量。

## 常用启用片段

低延迟 Solana 双订阅：

```dotenv
INTAKE_SOLANA_LOGS_WSS_ENDPOINT=wss://mainnet.helius-rpc.com/?api-key=<API_KEY>
INTAKE_SOLANA_GRPC_ENDPOINT=https://laserstream-mainnet-tyo.helius-rpc.com
INTAKE_SOLANA_GRPC_TOKEN=<provider-x-token>
INTAKE_SOLANA_PREPROCESSED_WSS_ENDPOINT=wss://beta.helius-rpc.com/?api-key=<API_KEY>
```

BSC NewBlock speculative intake：

```dotenv
INTAKE_BSC_NEWBLOCK_ENABLED=1
INTAKE_BSC_NEWBLOCK_TARGET=enode://<gateway-pubkey>@<host>:<port>
```

wantfeed 小范围实验：

```dotenv
INTAKE_WANTFEED_ENABLED=1
ENGINE_OBSERVE_PEERS=/ip4/<host>/tcp/<port>/p2p/<peer-id>
# 可选：有供块能力的热点 peer；仅在 1 秒内 want 过同一 exact CID 时作为延迟约 250ms 的 hedge 加入该 CID 的 outbound race
ENGINE_DYNAMIC_PEERS=/ip4/<host>/tcp/<port>/p2p/<peer-id>
```

授权上传侧 hints（需要先在同机运行认证后的 webhook/插件 producer）：

```dotenv
INTAKE_UPLOAD_HINT_ENABLED=1
INTAKE_UPLOAD_HINT_ENDPOINT=http://127.0.0.1:16062/events
```

参考 producer：`cmd/upstreamhint` 是本仓库内的零依赖装配参考实现——上传管线把即将 pin 的原始字节 POST 到 `/v1/hint?kind=image|metadata&layout=v1-raw|v0-pb|v1-pb`，服务用 R279 精确验证过的标准 UnixFS importer 布局本地算出最终 CID，再以 `trust=hint` 的 NDJSON signal 从 `/events` 流出。这让预热领先量等于上传→链上间隔（秒级到分钟级），不需要等待任何链上可见性。生产集成时，认证/验签/限流层仍在 producer 之前的反向代理或插件内；layout 必须与上传端真实 pin 配置一致（当前 pump/Pinata v3 风格为 `v1-raw` 主导，见 R279），不一致时 CID 会在链上 URI 对账时自然暴露为 miss，不产生错误绑定。

## 当前边界

- 尚未接入 production `transactionSubscribe`、preconf 或 deshred adapter；`preprocessedSubscribe` 是显式付费 speculative source。
- Solana gRPC/WSS 的 `confirmed` 是产品绑定信任级别；当前为速度使用 processed 证据，不是 finalized 语义。
- 第一层可横向扩展，但不是零代码动态插件系统；新增 source 仍需 adapter、`SourceSpec`、测试和统一 admission。
- 不主动给 peer 推送 block/content；want/have 当前只作为需求观测。
- 尚未接入通用 P2P 内容/CID 广播源；当前固定 Pinata advertisement 采样不是 P2P 广播，wantfeed 也只是需求信号。upload hints 的认证/验签层不在本仓库默认装配内（`cmd/upstreamhint` 为未认证 loopback 参考实现）。
- 非 IPFS HTTP(S) 内容不在核心收集目标内。
