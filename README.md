# ipfs-accelerator

候选版本 0.4.0-rc.8 的共享任务接口与指标见 [v0.4](docs/V0.4.md)，回归见 [R236](docs/rounds/R236.md)，香港实时对照见 [R235](docs/rounds/R235.md)。下文 v0.3.0-rc.6 为历史基线。

研究优先降低 5 秒仍无正确头像的比例，兼看 3 秒、10 秒和最终失败率。见[实时双节点对照](docs/rounds/R183.md)。见[长尾基线](docs/rounds/R175.md)。

[v0.3 设计草案](docs/V0.3.md) 说明网关接入边界、延迟兜底和灰度验收。

## v0.3.0-rc.6 隔离试点

新部署默认 full，通过 [APP_MODE](deploy/production/README.md#选择部署模式) 选择 preheat、gateway 或 full。Intake/Acquisition 环境变量已按层重命名为 `INTAKE_*` / `ACQ_*`，旧 `PREHEAT_*` 不再兼容。其余选项见 [.env.advanced.example](.env.advanced.example)。

[配置按作用域速查](deploy/production/README.md#配置按作用域速查)列出只预热、只开网关和双链预热的最少改动。

选择 APP_MODE=gateway 或 full 后，同一端口用 /ipfs/{CID} 读取原始内容；首图关键路径只交付 hash-verified 原图。`/ipfs_v2/`、统一缩略图 worker、旧 logo profile 和专属 Pinata 转换/raw 竞速已移除，不再把 WebP 转换放在读取关键路径。[配置和回退](deploy/production/README.md)。

[独立双节点测速](deploy/production/README.md#独立双节点-ab-测速)使用 ab-isolated profile，不依赖现场 Kubo。

同源 A/B 测速见[部署说明](deploy/production/README.md#同源-ab-测速)。已有加速网关时构建最新镜像，执行 `docker compose --profile ab run --rm --no-deps ab`。

BSC 输入源竞速测速见[部署说明](deploy/production/README.md#bsc-输入源竞速测速)。配置任意标准 BSC WebSocket 后执行 `docker compose --profile feed-ab run --rm --no-deps feed-ab`；Shrine adapter 默认内置。

同一 CID 共享读取。默认 GATEWAY_FILEBASE_FALLBACK=1 允许 demand 冷读把 CID 发给公共 Filebase，并从下载开始参与 trustless 竞速，仅适用于允许披露的公开内容。详见[配置和限制](deploy/production/README.md)。

可选只读 Gateway。设置 `APP_MODE=gateway` 或 `APP_MODE=full` 后，同机应用可用 `http://127.0.0.1:18080/ipfs/<CID>` 获取 metadata 和原图。GATEWAY_MAX_FILE_MB 默认 8，可设为 1–16 MiB，超限自动走 Kubo 流式响应。KUBO_GATEWAY 仍指向原 Kubo。只读入口默认 GATEWAY_BIND=127.0.0.1，若改为 0.0.0.0，请先限制允许访问的来源。详见[范围和回退](deploy/production/README.md)。

默认启用 Solana、BSC Flap 和实验性 IPNI 广告采样（INTAKE_IPNI_ENABLED=1），查询路径为 `/tokens/bsc/<合约地址>`。只需 BSC 时再添加 `INTAKE_SOLANA_ENABLED=0`。详见[部署说明](deploy/production/README.md)。

仅连接宿主机已有 Kubo。Linux x86_64，Compose v2。默认地址为 127.0.0.1 上的 RPC 5001 和网关 8080。Kubo 如发布到宿主机 docker0，可设置 KUBO_ALLOW_DOCKER0=1 并指定对应的 RPC 和网关地址。非标准端口先按照 [.env.example](.env.example) 配置同一目录的 .env。开启后向指定节点写入内容并 pin，请先确认目标节点。

```sh
docker compose up -d
docker compose logs -f --tail 100 accelerator
```

[部署和日志说明](deploy/production/README.md) · [外接节点与性能记录](docs/rounds/R148.md)

加速器启动时用自己的 libp2p 身份预连 Pinata 和 WN6。通过 .env 的 ENGINE_EXTRA_PEERS 追加 Bitswap 源，ENGINE_PEERS 可替换默认列表。详见[直连实测](docs/rounds/R151.md)。

VM 上生成预编译发布目录可执行 ./deploy/production/package.sh，产物为 dist/ipfs-accelerator-0.4.0-rc.8-linux-amd64。现场无需安装 Go。

## 历史研究工作区与原生接入

原有 research/tools/gateway 仅保留为历史实验源码，v0.2.0 镜像不打包它。旧版本内嵌节点的端口与在途标记不适用于外接节点。

fetchd 从发币信号解析 metadata 和图片。对没有子路径的 IPFS CID，它让 Go 定向 Bitswap、上游 HTTP 网关和 Kubo pin/add 并行工作。任一路径完成校验和写入后即可读取并做内容检查，pin/add 在后台继续收尾，fetchd 保存 SQLite 映射。图片流量继续走 Kubo Gateway。支持的事件源和查询接口见 [fetchd 文档](services/fetchd/README.md)。

## Git 工作区

版本库保留 Go 和 Python 源码、构建脚本、实验模板、依赖清单与手写报告。本地工具链、数据库、抓包、运行数据和生成附件不入库。克隆后在仓库根目录执行 `python3 research/experiments/research_tree.py` 生成两版研究树。[实验附件](docs/results/README.md) 中的结果链接需要对应实验数据。提交前可用 `git add --dry-run .` 检查范围。

## 接手与查阅

- [研究树](docs/RESEARCH_TREE.md) 与[交互版](docs/research-tree.html)按研究问题串联协议证据、实验分支和待验证事项。

- [AGENTS.md](AGENTS.md) 说明当前状态、工作边界和验证方式。
- [研究总报告](docs/REPORT.md) 按 Round 记录结果，[浏览器研究索引](docs/BROWSER_RESEARCH.md) 凭编号定位数据。
- [实验入口](research/experiments/README.md) 按研究问题列出采集与复算脚本。
- [用户首访基准](docs/WS_BENCHMARK.md) 及 [逐条对照](docs/results/ws-comparison.html) 用于区分预热时间和用户加载时间。

## 项目布局

产品主干 ownership 压平为 **Intake → Acquisition → Serving/Retention** 三层，见 [架构 ownership](docs/ARCHITECTURE.md)；第一阶段 source 矩阵和配置见 [Intake 能力手册](docs/INTAKE.md)。早期 L0–L5 只是研究分析框架，不再作为代码分层目标。

- `cmd/accelerator` 装配并构建唯一常驻二进制 `acceleratord`。
- `cmd/bsc-blockfeed` 和 `internal/chainfeed` 是 BSC 第一层 Intake source adapter：`chainfeed/bsc` 只做标准 eth/68 `NewBlock` consumer，`chainfeed/platforms` 解码 Flap/Four.meme/GraFun calldata，`chainfeed` 输出带 `trust=speculative` 的统一 `Signal`，可经 loopback NDJSON stream 接入统一 admission。bsc-gateway 保持纯同步推送，不承载平台解析；该模块不直接下载、pin 或绑定 token。
- `internal/engine` 当前是过渡中的 Acquisition + Serving 实现，仍混合下载编排、raw gateway、fallback 和 cache；后续整理按三层 ownership 收敛，不再增加架构层。
- `internal/retrieval` 是 Acquisition 内部实现：direct Bitswap peer race/batch、验证、完整 UnixFS block set 和 provider health。
- `internal/pinning` 是 Serving/Retention 内部实现：`pin/add` 生命周期、去重、补 pin 和后台重试。
- `internal/race` 是本地 Kubo 网关间的可验证读取竞速实现。
- `services/fetchd` 当前是过渡中的 Intake + Acquisition control：链上/发射台/DA source、signal admission、token 绑定、metadata→image 编排、状态和查询 API。它不再拥有默认传输竞速。
- `services/field` 是生产 Python 运行时装配：supervisor、配置、BSC/Solana wiring、增强图片服务、IPNI watcher/probe 和健康检查。生产代码不得反向依赖 `research/`。
- `deploy/production` 只保留部署交付物：Compose/Docker 文件、锁文件、打包脚本和部署文档；`deploy/build.sh` 与 `deploy/start.sh` 是本机原生开发入口。
- `tests/field` 是 field 服务测试；`tests/tools` 只放测速/隔离测试辅助二进制。
- `research/experiments` 是通用实验 harness，`research/rounds` 保留各 Round 的一次性采集/复算脚本，`research/tools` 保留非生产研究工具。研究目录可以依赖生产源码，生产目录不能依赖研究目录。

## 构建与自检

主机 211 已在 /home/rms/ipfs-accelerator 创建独立 Python 虚拟环境，.tools 软链接复用旧项目中的 Go 和缓存，迁移旧目录前需先替换 .tools。其余机器使用系统 Go 1.26.12、Python 3.12 和 OpenSSL 3。首次在空目录安装 Python 依赖可执行前三行。

```sh
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements-dev.txt
make check
.venv/bin/python research/experiments/health_smoke.py
.venv/bin/python research/experiments/live_compare.py 65
.venv/bin/python research/experiments/summarize.py runs/paired-*/results.jsonl
```

`make check` 是标准本地/CI 护栏：Go build/vet/test、核心 Python 测试、field 测试、Compose 配置校验和发布目录 smoke。实验命令仍需按需单独执行。

health_smoke 使用隔离节点和回环 API。live_compare 仅用新的 PumpDev 事件测试两套独立 Processor，使用 --swap 交换启动顺序。汇总只接受以 end 结束的完整日志。请按需选定轮次。运行目录包含实验数据，默认不入库。

## 接入自有 Kubo

从项目根执行以下命令前，请先把 IPFS_API 和 IPFS_GATEWAY 设置为目标测试节点地址。RPC 只支持本地回环 HTTP 数字 IP 加端口或绝对路径 unix:///...。两进程必须使用同一地址。未指定地址时合并启动脚本拒绝启动。

```sh
./deploy/start.sh
```

默认查询接口绑定 127.0.0.1:8711，SQLite 位于 runs/fetchd.sqlite。按原 fetchd 选项配置订阅。仅本机受信任进程可访问 socket，Go 的 POST /v1/warm 请求体包括 cid、limit、api。进程内使用 OpenSSL 生成临时身份。单任务 6 秒，预热最多占 4 个任务位，含用户触发时总上限 6，每波最多 4 个块，64 块、深度 8、累计 4 MiB，限 sha2-256 的 raw 与 UnixFS 文件。定向 Bitswap 路径按根、子块到达顺序逐块校验写入，核对 block/put 返回的 CID 和大小。完整 CAR 仍先校验全树。直接路径失败保留原回源。运行中若 Go 退出，fetchd 可继续工作，需重启整组以恢复 Go 路径。

当前实现只支持同机部署。HTTP 或 Pin 先成功后，已发起的 Go 请求可能继续写入，direct_written 和 ipfs_import_direct 分别表示写入回执与被选中路径。写入不具备事务回滚，pin 收尾由 fetchd 后台管理，未添加 TTL。配置磁盘预算后再做长期运行。

## 独立 WebSocket 用户基准

```sh
./deploy/build.sh
.venv/bin/python research/experiments/ws_user.py 95
.venv/bin/python research/experiments/ws_user.py 95 --swap
```

每次输出全新的 runs/ws-* 目录。实验只接入 Solana 实时源，使用三个隔离 Kubo 和两个预热队列，避免在生产节点运行。默认按无预热、原策略、合并版顺序启动，--swap 反向启动。用户流独立订阅 Solana processed 日志，只有解析 CreateEvent 后才发请求。以本机收到消息的时间为 T0，三端立即各自 GET metadata，解析 JSON.image，随后 GET 原图，校验文件头。统计到读完整张图，总预算 10 秒。仅允许无子路径 IPFS 根。脚本运行期间请勿将公开网关的限流测试当作容量测试。

完成后在项目根目录将日志路径传给 research/experiments/ws_metrics.py 和 research/experiments/ws_view.py，后者输出可离线查看的 HTML。一个命令可以接收多轮日志。仅使用包含 end 的完整日志。--partial 仅用于观察进度。WS 未订阅成功或断开后的不完整窗口单独记录，不算作零请求成功。

预热使用 PumpDev、PumpPortal 和 Chord，按来源和 token 去重，保留四个 worker、pin、HTTP 竞速和重试。当前版本在某 HTTP 网关返回 429 后对两个组同时暂停该网关 60 秒。未设置该冷却的早期结果应单列。两个预热组均不接收用户 WS 事件。用户 GET 会让 Kubo 自行拉取，并可能帮助后续 pin 成功。不能把用户请求后的 pin 完成率直接解释为提前命中率。

## P0 用户请求和预热重叠

同一节点的 Go 服务按根 CID 合并在途任务。预热调用私有 Unix socket 的 POST /v1/warm 等待完整回执。网关接收 GET 后可向同一 socket 发 POST /v1/demand，JSON 字段 cid、api、limit 与 warm 相同，hot 仅在本地文件完整可读时为 true。立即返回 state、age_ms 和 written（已确认写入的块字节数）。start、join_warm、join_demand、local_root、busy 均继续普通 Kubo GET。单次调用超时或失败也要回源。单块以完整哈希校验为边界。重复请求可加入已有作业，不能读取未校验的块前缀。先发任务决定本次下载预算，后加入者仍按自身上限检查 warm 回执。

实验网关入口见 research/experiments/demand.go。只有 LAB_P0=1 的 merged 实验节点启用，Unix 调用上限 15 ms。deploy/start.sh 不会替换外部 Kubo 网关，外部网关需另接上述通知。实验目录 bin/pre-p0 是本次改动前保留在 VM 的 Go 对照二进制，构建脚本不会生成它。两组共用修正后的 Python 代码。

```sh
./deploy/build.sh
LAB_P0=1 .venv/bin/python research/experiments/ws_user.py 90
LAB_P0=1 .venv/bin/python research/experiments/ws_user.py 90 --swap
.venv/bin/python research/experiments/p0_metrics.py runs/ws-具体目录/events.jsonl
.venv/bin/python research/experiments/overlap.py
```

overlap 使用 VM 上既有两轮历史真实图片，独立建仓。与 WS 新币首访分开解读。该脚本只检查在途挂接和摘要，Kubo 仍可自行从网络拿块。

预热单块 metadata 时，fetchd 传 metadata=true。Go 路径在完整块通过校验后提前读取 JSON.image，仅提取根 CID 触发一次任务，状态 join_early 表示后来的请求加入这次预取。该优化不会代替 fetchd 的解析、校验与 pin。任务忙时可跳过。默认脚本的 metadata 上限为 1 MiB。网关请求本身不启用递归预取。

同款加速器只改变启动时间的对照使用 `.venv/bin/python research/experiments/overlap.py --paired`。每张图轮换提前侧和按需侧，记录中 merged、second 是提前侧的首、次请求，cold、other_second 是按需侧的首、次请求，heated 指示实际使用的节点。复算用 `.venv/bin/python research/experiments/overlap_metrics.py runs/overlap-具体目录/events.jsonl`。

## P0 来源对照与提前调度

fetchd 的 --early-ws-roots 仅在提供本机加速器 socket 且启用 PumpPortal 风格的订阅时使用。该选项让 WebSocket 收到的根 CID 先进入定向下载，常规队列继续负责持久化、重试和 pin。--chord-delta 跳过 Solana Chord 初次非空列表中的 mint 与图片组合。两个选项默认关闭。实验可按下列顺序运行，避免并发建立多个同源 WS。

```sh
.venv/bin/python research/experiments/source_probe.py 105
.venv/bin/python research/experiments/source_metrics.py runs/sources-具体目录/events.jsonl
.venv/bin/python research/experiments/http_overlap.py 125
.venv/bin/python research/experiments/http_metrics.py runs/http-具体目录/events.jsonl
LAB_P0=1 LAB_HINT=1 .venv/bin/python research/experiments/ws_user.py 90 --swap
LAB_P0=1 LAB_HINT=1 .venv/bin/python research/experiments/ws_user.py 65 --chord-delta
.venv/bin/python research/experiments/p0_metrics.py runs/ws-具体目录/events.jsonl
.venv/bin/python research/experiments/hint_metrics.py runs/ws-具体目录/events.jsonl
```

LAB_HINT=1 让 base 和 merged 使用相同版本的加速器、相同的网关通知与预热来源，只有 merged 在队列之前额外提交 WS 根。--chord-delta 对两个预热组同时生效。HTTP 实验独立统计，限受支持的公开 HTTPS 地址，避免将未覆盖的 URL 当作 IPFS 失败。

批量对照可用 `.venv/bin/python research/experiments/hint_loop.py --rounds 2 --seconds 90 --chord-delta`。该入口串行创建独立仓库，按轮次交替启动顺序，保留每轮原始记录并生成两份指标的合并文本。默认两轮，遇到订阅错误会在本轮结束后停止。运行前检查磁盘剩余空间，研究数据仅在 runs 下保存。

## 图片 CID 直接发现的 Round 记录

每个独立实验分配一个 Round 编号，结论写入 docs/rounds/R编号.md，docs/REPORT.md 追加索引。每轮注明假设、窗口和样本分母、数据路径、关键时间差、异常、后续决定。历史可达性测试和实时竞速分开，不按最终成功样本重算全部覆盖率。实测记录保留在 runs 下。下面三条实时命令必须依次完成，避免同源订阅冲突。

```sh
.venv/bin/python research/experiments/logo_sources.py 65
.venv/bin/python research/experiments/logo_page.py 72
.venv/bin/python research/experiments/logo_page.py 65 --reuse
```

每轮打印独立 runs 目录。完成后记录 events.jsonl 和 summary.txt。复算命令为 `.venv/bin/python research/experiments/logo_metrics.py runs/具体目录/events.jsonl`。页面取图提示与用户读图独立，--reuse 同时启用页面长连接和基于 WS metadata 的 EarlyRoots，两个处理条件变化不可用作单因素因果推断。历史 R02、R03 依赖已有 runs/ws-rad_wpec 记录，使用 research/experiments/logo_http_check.py 和 research/experiments/logo_cdn.py 向标准输出写 JSONL。

## NATS 历史兼容性与浏览器观察

VM 上使用 .browser-env 的 Playwright 与 .browser-cache 的 Chromium，均与 fetchd 运行环境分离。历史地址只做匿名服务问候检查，不发送 CONNECT 或 SUB。临时浏览器只观察正常页面收到的消息。不要将历史认证值或完整 WebSocket 帧写进实验记录。

```sh
.venv/bin/python research/experiments/nats_info.py
.browser-env/bin/python research/experiments/nats_page.py advanced 25
.venv/bin/python research/experiments/nats_match.py
.venv/bin/python research/experiments/stream_metrics.py runs/stream-match-具体目录/events.jsonl
```

nats_match.py 用 R05 已核对的公开代币页为固定样本，另订阅同时段链上新币事件，独立 Kubo 解析图片根。浏览器和链上记录分别位于两个 runs 目录，由链上日志里的 browser 记录关联。复算需要保留 R05 的 runs/logo-keep-y15qlokn/events.jsonl。报告索引见 docs/REPORT.md。

## 公开页面对照

使用 .browser-env 内的 Playwright 和独立的 Chromium、Firefox。脚本在 runs 下创建新目录。默认不登录，受到限制的页面不作负样本。Four.meme 独立信息查询在本轮收到 403 后默认关闭。

```sh
.venv/bin/python research/experiments/platform_round.py 90 chromium gmgn axiom padre dex
.venv/bin/python research/experiments/bsc_round.py 95
run=$(mktemp -d "$PWD/runs/public-list-XXXXXXXX")
.browser-env/bin/python research/experiments/public_pages.py "$run" firefox 60 flap ray pump
.venv/bin/python research/experiments/check_list.py "$run/ray.jsonl" 20
.venv/bin/python research/experiments/check_list.py "$run/pump.jsonl" 20
.venv/bin/python research/experiments/list_metrics.py "$run"/*.jsonl
.venv/bin/python research/experiments/ray_live.py
.venv/bin/python research/experiments/ray_live.py --retry-busy
```

首两轮可向 research/experiments/page_metrics.py 传入 events.jsonl。列表核验用 research/experiments/list_metrics.py 加 list-check 目录下的 events.jsonl。实时配对用 research/experiments/ray_metrics.py 加 ray-live 目录下的 events.jsonl。均使用 .venv 的 Python。

## VM 人工浏览

在本机 IPFS 工作区执行 `./warp browser`，保持终端打开。出现就绪提示后，在本机浏览器打开 http://127.0.0.1:6080/ 。VM 端启动独立的 Firefox 临时桌面，页面由使用者手动操作。可以从远端 Firefox 菜单进入「更多工具 → Web 开发者工具 → 网络」。本机浏览器自己的开发者工具只会显示桌面传输。

SSH 仅在本机 127.0.0.1:6080 监听，VM 侧使用项目 .desktop 目录和临时目录中的私有 Unix 套接字。仅在可信的单用户本机使用。禁用双向剪贴板。一次只允许一个查看连接。不要分享个人会话、Cookie 或原始抓包文件。此入口不启动实验或页面采集。

仅关本机标签页不会结束远端会话。在启动终端按 Ctrl+C，或在远端 Firefox 菜单选择退出。正常退出时清理内存文件系统中的临时会话目录，下次需要重新登录。浏览器下载不属于研究归档。已安装的运行依赖为 Firefox、TigerVNC、Fluxbox、aiohttp 和项目内的 noVNC 静态资源，启动器为 research/tools/manual_browser.py。
