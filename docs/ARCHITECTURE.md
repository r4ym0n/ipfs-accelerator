# 产品架构 ownership

本文档是当前产品主干的唯一架构入口。早期研究里的 L0–L5 只是分析框架，不再作为代码分层目标；产品 ownership 压平为三层。`flight`、`retrieval`、`pinning` 是实现细节，不是和三层平行的架构层。

## 主干

```text
1. Intake  ──>  2. Acquisition  ──>  3. Serving / Retention
信号接收        CID 处理、获取与物化        服务与保留
```

### 1. Intake：信号接收

职责：尽可能早、尽可能广地接收 CID 相关信号，并把不同来源整理成统一输入。信号里可以携带来源本身直接给出的 token/metadata 绑定证据，但本层不下载、不解析派生内容。当前唯一的过渡例外是 IPNI probe：DA advertisement 只给未类型化 multihash，adapter 需要做有界分类/校验才能输出准确 kind；这不改变完整内容获取、重试和 pin 仍归 Acquisition/Serving 的边界。

输入包括但不限于：

- launchpad / 链上 WebSocket、gRPC 与确认日志；
- IPNI / DA advertisement；
- Bitswap want / have 等网络需求或可用性信号；
- NewBlock/calldata decoder、RPC polling；
- mempool calldata 等后续可插拔 source adapter。

输出是统一 `Signal`，而不是直接下载命令。CID 是第一类工作单元：业务 gateway 按 CID 读内容，所以合理的 CID 预加载不需要等待 token 绑定；token 关联主要用于发现 metadata→image、判断优先级、记录指标和发起持久处理，不是下载或 gateway serving 的前置条件。当前实现里 `Signal` 承载 source 输入证据，`Candidate` 是它进入 admission 后增加重试/队列状态的内部类型；`upstream_gateway` 是可选上游提示，只会在 admission/传输层收口为引擎允许的符号化 upstream：

```text
Signal {
  chain?, token?,
  cid?,                    # IPNI / want / have 等未绑定 CID hint
  metadata_ref?, image_ref?,
  kind,                    # metadata / image / token_event / unknown
  source,                  # launchpad / log / ipni / da / want / have / newblock / ...
  trust,                   # confirmed / speculative / hint
  upstream_gateway?,
  observed_at
}
```

`trust` 的含义必须保守：`confirmed` 是可接受 token 绑定的可信链上、发射台或显式配置平台信号；`speculative` 是可能提前但不能绑定 token 的内容线索；`hint` 只是需求或可用性信号，不证明内容绑定甚至不证明对方真的持有内容。当前 admission 已按这个语义收口：`confirmed` 的 token 事件才写入 token ownership 和持久处理队列；非 confirmed 输入不入队、不占 token binding，但其中的 CID/metadata/image 引用可以立即走 speculative prewarm。confirmed metadata 的提前预热也由 admission 统一路由，不再由 source adapter 直接触发。未绑定引用在进入预热前先经过 source+trust 令牌桶和短 TTL 内容去重；这些是资源安全阀，不改变 trust 语义。

硬边界：

- source adapter 可以横向增加，但不能绕过统一 admission/binding。
- confirmed launchpad/chain event 可以携带可信 token 绑定证据。
- DA、calldata、want/have 默认只是 speculative/hint；它们可以立即触发 CID prewarm，但不能提前冒充 confirmed token 绑定。
- source adapter 不拥有重试、下载、pin 或 gateway 语义。

### 2. Acquisition：CID 获取与物化

职责：把统一输入变成本地可验证、可组装、可读取的完整内容。

包含：

- admission、统一 binding、去重、优先级和在途合并；
- Bitswap / verified HTTP / CAR 等传输竞速；
- hash、DAG reachability、UnixFS 完整性和大小上限验证；
- 本地热 cache 和向本地 Kubo blockstore 写回；
- metadata CID → image CID 的链路推进。

硬边界：

- 任何上游字节都不能因为来源域名可信而跳过 CID/DAG 验证。
- `flight` 只是这一层内部的一次任务状态/去重单元。
- `retrieval` 只是这一层内部的传输机制。
- 底层 `retrieval` 不知道 token 业务归属；只有 Acquisition 编排侧可以处理 metadata→image 绑定。

### 3. Serving / Retention：服务与保留

职责：把已经验证/物化的内容快速提供给读者，并保证本地节点保留它。

包含：

- raw/enhanced gateway 读取、共享请求合并、读取 fallback；
- gateway 侧短 TTL 文件 cache；
- `pin/add`、补 pin、后台重试和长期保留；
- 必要时对外 provider announcement。

硬边界：

- 本地 Kubo node 是权威持久副本；gateway 不是与节点平行的另一套存储事实。
- gateway 可以读取 acquisition 的在途已验证数据或自己的短 TTL cache，但不能把 cache 当成持久证据。
- `pinning` 只是这一层的保留机制，不是独立主干层。

## 当前代码 ownership 映射

| 当前代码 | ownership | 说明 |
|---|---|---|
| `internal/chainfeed` / `cmd/bsc-blockfeed` | Intake source adapter | 标准 eth/68 `NewBlock` consumer 与平台 calldata decoder；只输出统一 `Signal`，通过本地 NDJSON stream 交给 admission，不下载、pin 或绑定 token |
| `services/fetchd` | transitional Intake + Acquisition control | Python 控制面：source adapter（含 wantfeed intake adapter）、统一 signal admission、token/metadata/image 绑定、重试和查询 API；目前同时承担第一层输入和第二层编排 |
| `services/field` | runtime composition | 生产装配、配置、supervisor、健康检查；不是数据面一层 |
| `internal/engine` | transitional Acquisition + Serving | 当前仍混合 `flight` 编排、raw gateway、fallback、cache；后续整理必须按上表 ownership 收敛，而不是继续增加层数 |
| `internal/retrieval` | Acquisition implementation | direct Bitswap/provider race、block set 验证等传输实现细节；入站 want 只作传输侧观测 tap，真正的 Intake adapter 在 `services/fetchd` |
| `internal/pinning` | Serving / Retention implementation | `pin/add` 生命周期、去重、补 pin 和后台重试 |
| `internal/race` | serving experiment/utility | 本地 Kubo gateway 间可验证读取竞速，不是独立产品层 |
| external Kubo | authoritative blockstore | 最终持久 blockstore、pin 和默认 IPFS gateway |

## 新增输入源的要求

新增 WebSocket、gRPC、DA、NewBlock decoder 或 want/have 输入时，只允许做三件事：

1. 实现 source adapter，并显式声明 `SourceSpec`（chain、transport、可能输出的 kind/trust、是否会绑定 token）；
2. 输出统一 `Signal` 并准确标注 `trust`；
3. 接入统一 admission/binding；非 confirmed 输入必须接受统一限速和短期去重。

新增输入源不得直接修改 acquisition 核心、创建私有去重队列，或直接执行完整 download/pin 逻辑；IPNI probe 的有界分类和已验证单块写回是当前显式记录的过渡优化，不能推广到其他 source。注册后的 source 只能发送自己 `SourceSpec` 声明过的 kind/trust 组合；未声明形状属于 adapter bug，会在 admission 被拒绝并计数，不进入去重、绑定或下载。这样第一层才能横向扩展，而第二、第三层保持稳定。

配置命名跟随同一边界：source 与 admission 使用 `INTAKE_*`，Acquisition 的产品级预热/写回开关使用 `ACQ_*`；`ENGINE_*` 只保留给底层 transport、peer、cache 和高级调优实现细节。第一层当前 source 矩阵、启用配置和测量结论见 [Intake 能力手册](INTAKE.md)。
