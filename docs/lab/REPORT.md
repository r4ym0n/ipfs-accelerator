# IPFS Relay 实验记录 · 2026-12-18 UTC

仅限本机隔离实验。Darwin arm64，Python 3.9.6，Docker Desktop 4.103.0 / Engine 29.10.2 linux/arm64。Cloudflare trace 返回 HK/HKG。没有接入香港生产或海外节点。HTTPS cid.contact/health、ipfs.io、DexScreener 和 BSC RPC 均返回 200，pump.fun 首页 403。ipfs.io 对首个元数据请求返回网关切换说明，不能用 HTTP 200 判断图片可读。

## CAR

python3 relay.py 的两个合成样本均通过正常、缺块及篡改检查。原 bash kubo.sh 因找不到 ipfs 退出，宿主 Kubo v0.43.2 归档 SHA256 与 release.json 一致但 version 退出 137。Docker 官方镜像版本 0.43.2，摘要固定在 push.sh。用不含私钥的离线临时仓库替代默认初始化。首次无 Identity 配置报 identity was not set，补充仅离线使用的占位 PeerID 后成功。

运行 bash push.sh 文件 原CID。两个 --network none 容器经标准流传 CAR v1，目的端先报 block was not found locally，再导入且不 pin，按原 CID 离线 cat 并 cmp。源端 add 仅支持能精确复现预期根的文件，不匹配直接退出。容器退出即清理。

|样本|原字节|CAR 字节|结果|
|---|---:|---:|---|
|PumpPortal 首条事件的 PNG，bafkreidqqaiwmuuynlu3igcpcbj2kkwtfstgx3d723ztuy2hwrupyeho5y|115095|115193|一致|
|relay.py fixture 合成多块 PNG|1080993|1081543|一致|

首例通过 gateway.pinata.cloud 获取。仅验证本机主动传输和 CID 保持，未测跨机认证、带宽及延迟。

## 事件冒烟

BSC PublicNode eth_subscribe logs，Four.meme TokenManager2 TokenCreate，从 data 第二个字读取 token，再按地址查平台详情。Solana 通过 PumpPortal subscribeNewToken 获取 URI，经 Pinata 网关读 metadata.image。前 20 条里 BSC 7 条均为 HTTP，Solana 13 条含 8 个图片 CID、3 个普通 HTTP、2 个不支持的元数据 URI。初次 urllib 网关请求出现 403，保留 initial.jsonl，后用 curl 重跑。按图片根去重，8/8 在 cid.contact 返回相同两个 Peer ID，分别指向 Pinata Bitswap 和 HTTPS。四并发，整次请求 435–1066 ms。该组用于选点。

## Bitswap 与定向连接

在独立 linux/arm64 容器用 Go libp2p + Boxo 验证。Docker 内 go get 遇到 x509 unknown authority，改在宿主用已校验 SHA256 的官方 Go 1.26.12 下载依赖和交叉编译。Darwin 探针退出 137。运行身份由 OpenSSL 临时提供，无监听端口、无 DHT 宣告、无块存储。通过 _dnsaddr.bitswap-v3.pinata.cloud TXT 获取 WSS 443 地址，按 IPNI 返回的 PeerID 校验连接。发 /ipfs/bitswap/1.2.0 WANT_BLOCK，允许 DONT_HAVE，仅接收本连接消息。块数据重新计算 CID。只把无路径 raw SHA-256 单块算作完整文件。

由前 8 CID 选点，后续 raw 图片先 2 个连通测试，再选 12 个交叉。bash bitswap.sh 2 14 paired。相邻两件一对，首轮 A 冷 B 热，次轮 B 冷 A 热。冷组断开重拨，热组复用。容器启动、事件和路由耗时均未计。24/24 块匹配。

|轮次|冷连接 P50 ms|复用 P50 ms|
|---|---:|---:|
|首次读取，各 6|931.5|413.5|
|再次读取，各 6|699.5|63.5|
|合计，各 12|910|184.5|

冷连接拨号 P50 626.5 ms。第一次两组文件大小不同，第二轮可能命中上游缓存。实验证明指定端点可供块且复用节省拨号，不能直接推算生产 Kubo Peering.Peers 收益。观测到的是应请求返回的块，CAR 推送由实验程序触发，没有验证陌生节点会接收无请求的 Bitswap 块。

## DHT 与地理分布

Kubo CLI 的 routing findprovs 支持 --num-providers=20。无在线 Kubo 仓库，采用同上限和 15 秒超时的 go-libp2p-kad-dht 客户端替代 providers.py，启动后等待 12 秒，4 并发。bash bitswap.sh 2 10 dht 和 bash bitswap.sh 14 26 dht。均为较早已发现的 CID，不能代表发币瞬间。

|组|路由表大小|首条 P50 / P95 ms|有返回|查询到时限|不同 Peer|本组 Top1 覆盖|
|---|---:|---:|---:|---:|---:|---:|
|前段|28|439 / 2869|8/8|5/8|18|8/8|
|后段|51|496 / 1561|12/12|11/12|15|12/12|

前段满覆盖的 12D3KooWN6PX… 在后段也覆盖 12/12。DHT 记录没有验证供块，和 Pinata 的直接测试分开。后段按 Peer 汇总多地址，用 [DB-IP Lite 数据镜像](https://github.com/sapics/ip-location-db/tree/main/dbip-country) 在本地映射公网 IPv4，来源 [DB-IP](https://db-ip.com/)。单一国家为美国 5、芬兰 2、德国 1、英国 1。多国为德国/芬兰 2、巴西/德国 1、加拿大/美国 1、巴西/韩国 1。未知 1。忽略 IPv6，地址可能经转发。Pinata 两域名解析到相同两条 IPv4，bitswap-v3 的 Cloudflare trace 为 HKG，源站地域未知。

## 复现

依赖 websockets 13.1。所有 JSONL 为本地研究记录。首次启动使用空实验目录保存输出，勿覆盖原始记录。Go 依赖见 probe/go.mod。统计 P50 为普通中位数，P95 为最近秩。

```bash
mkdir -p .lab-kubo
(cd probe && GOOS=linux GOARCH=arm64 CGO_ENABLED=0 go build -o ../.lab-kubo/probe-final .)
python3 live.py 300 > live.jsonl
python3 resolve.py 20
python3 resolve.py 1000
python3 ads.py 120 direct > direct.jsonl
python3 live.py 120 | tee trial.jsonl | python3 realtime.py > results.jsonl
python3 live.py 75 | tee fasttrial.jsonl | python3 realtime.py fast > fast.jsonl
```

resolve.py 的上限指输入事件数，实际去重 CID 单独统计。live.py 第一次 300 秒采集到时抛出 TimeoutError，记录保留，后续已处理正常到时退出。Flap 另开订阅，随后整合进 live.py。解码参考 [Flap 合约](https://docs.flap.sh/en/flap/v2/developers/deployed-contract-addresses)、[TokenCreated](https://docs.flap.sh/en/flap/developers/wallet-and-terminal-and-bot-developers/parse-token-meta)、[Four.meme](https://github.com/four-meme-community/fourmeme-docs/blob/main/docs/create-guide.md)、[PumpPortal](https://pumpportal.fun/data-api/real-time/)。

## 首轮汇总与决策

2026-12-18 06:57–07:06 UTC 不同窗口合计按交易去重 143 笔（Pump.fun 91、Flap 25、Four.meme 27），按图片 CID 字符串去重 93 个，首次出现归属 Pump.fun 75、Flap 18。事件新增不保证图片首次上传，CID 来自元数据声明，只有成功读取组另做内容校验。下列各组部分重叠，不相加。

* 分批解析基线 110 笔。67 笔有 CID（60.9%），其余 43 笔（39.1%）含 26 个普通 HTTP（23.6%），8 个不支持的元数据 URI（7.3%），9 个 curl 失败（8.2%，HTTP 429）。其中 Four.meme 21/21 是普通 HTTP，Flap 12/21 取得 CID，Pump.fun 55/68 取得 CID。未把 HTTP 地址重算为 CID。
* IPNI 基线 63 个唯一根全部有记录，整次 HTTP 查询 P50 512 ms，P95 1483 ms。前 8 选出的同一 Pinata Bitswap Peer 和 HTTPS Peer 各覆盖后 55/55，另 1 个 CID 有 Filebase 的两个 Peer。仅能说明此索引的集中度。不可将 HTTP 端点当作第二个独立 Bitswap 副本。

### 实时端到端

两条实时订阅按交易取交集 25 笔（两次接收差最大 28 ms），不筛成功。A 用公共网关读元数据，B 遇到 raw 元数据先向指定 Peer 请求并验哈希，无法命中时走原流程。两边均通过各自复用的 Bitswap 连接读 raw 图片，重算 SHA256 CID 后封装 CAR，推送至每条独立的新 Kubo 容器。T0 为各自收到 WS 事件的本机时间，终点为离线 cat 完成、字节一致并退出容器。无路径、raw、SHA256 单块限制。两组并发可能影响上游缓存和配额。

|配对全部 25 笔|0.5 s|1 s|3 s|10 s|未完成|
|---|---:|---:|---:|---:|---:|
|A 网关元数据|0%|0%|0%|48%|13/25|
|B 优先 Bitswap|8%|8%|44%|56%|11/25|

两组都成功 12 笔（10 个唯一图片根，Flap 5 笔，Pump.fun 7 笔），B 在 12 笔中均更快。P50/P95 从 5.77/7.18 s 降至 1.36/6.16 s。元数据阶段中位数从 5494 ms 降至 717 ms，图片阶段从 110 ms 增至 335 ms，导入与离线读取阶段从 166 ms 到 159 ms。B 有 9 笔元数据直接走 Bitswap，其余 3 笔含一次回退。B 单独成功两笔，A 均遇到网关错误。不能把限流或共享缓存效应归为协议收益。各自 12 笔传输的图片合计 1147917 字节，CAR 多 1175 字节，不含网络封装。

|各自完整窗口|成功|0.5/1/3/10 s 成功数|成功 P50/P95|失败率|
|---|---:|---|---|---:|
|A 120 秒|22/42|0/0/0/22|5.91/7.18 s|47.6%|
|B 75 秒|16/28|2/2/13/16|1.36/6.16 s|42.9%|

A 失败含详情字段缺失 6、网关 429 共 5、不支持的图片根 5、普通 HTTP 1、不支持元数据 1、DONT_HAVE 2。B 对应为 5、2、3、0、1、1。只看可尝试的 raw 图片分别成功 22/24、16/17。成功标准为按 CID 完整取回字节，未做图片解码。两窗口长度不同，主比较仅用交集。

### IPNI 预发现

用 cid.contact 的 Provider 信息取发布端，轮询其 head，按广告和首个 Entries 块的 CID 校验 SHA256，排除删除广告，记录本地读完时刻。没有校验广告签名、追完整前链或分页。索引端曾看到 Age 135 秒，240 秒轮询仅一个不同头。两轮直读各记录 29、22 个头，三个文件合计 51 个不同广告，1310 个不同 multihash。按每个 CID 最早事件关联，93 个图片根中匹配 20 个，4 个先于事件（Flap 5.30、8.64 秒，Pump.fun 5.20、98.48 秒）。部分事件不在监听窗口，比例不代表全网召回率。广告本身没有给出图片对应的代币，本次仅事后关联，未证明提前识别新币或已提前取回。

### 下一步

优先保留元数据和图片共用的出站 Bitswap 连接，DONT_HAVE 时再尝试其他来源。Four.meme 独立测 CDN 与平台详情就绪延迟。生产变更前仍须在隔离香港节点与海外节点做原生、Peering、海外 CAR 三组对照。尚无跨区认证传输、时钟同步、海外独立挽回率、生产带宽或长期 pin/GC 的数据。当前不建议据此直接上线或全量抓广告。

原始记录保存在本地 *.jsonl、.lab-kubo/*.log。python3 stats.py 重新统计首轮。公共网关触发限流后，扩样通过 python3 expand.py 1000 7200 单独采集，仅向定向 Peer 请求 raw 元数据，不走 HTTP 网关，按已有 CID 去重，目标合计 1000 或运行 7200 秒停止。记录在 expansion.jsonl，支持重新运行续采。扩样不测图片完整读取，不并入首轮对照。

## 第二轮 · 2026-12-18 07:11 UTC 起

### 已知 CID 的供块复核

从 expansion.jsonl 按出现顺序取首批 44 个相对于首轮新增、无路径、唯一的图片 CID，固定列表在 .lab-kubo/checklist。分别请求首轮选出的 Pinata 及 DHT 12D3KooWN6PX… 端点。相同清单，各用独立出站连接，每个文件新建断网 Kubo 容器。计时从请求首块到离线读完，包括容器启动。DHT 端前 5 条后重启了探针。CID 由 Pinata 元数据获得，这个筛选偏向 Pinata，不能据此评估新币事件的即时成功率。

|供块端|完整读出|DONT_HAVE|多块成功|成功 P50 / P95 ms|
|---|---:|---:|---:|---:|
|Pinata|44/44|0|8|545.5 / 1712|
|DHT 候选|26/44|18|7|471.5 / 1362|

dagrelay.py 验证 CIDv0/v1 的 SHA256，解析 raw、DAG-PB UnixFS 文件，拒绝目录和带路径的输入，不遍历目录。最多 64 次块访问、深度 8、CAR 4 MiB。重新构造 CAR 时保留收到的原始块及根 CID，和临时 Kubo 的离线输出逐字节对比。44 个文件共 7709327 字节，CAR 共 7715916 字节。包含最多 9 块的真实图片。

### 隔离容器之间主动推送

transport.py 和 probe/push.go 在 Docker 内部网络测试自定义 libp2p 流，未映射任何宿主端口。公开 Bitswap 获取和容器间传输分开，发送端由本机输入 CAR，接收端预置发送者 PeerID、预期根和文件摘要。双方经 libp2p TLS 核对身份，接收端确认允许后才传输，限时 12 秒、总上下文 20 秒。接收端检查单根头、导入隔离仓库并离线 cat 校验摘要后才返回成功。只支持本实验的单根 CAR v1 头编码，使用临时仓库随容器销毁，不适合直接作为公共服务。

8/8 多块图片通过，共 5195065 字节 CAR；从给发送进程写入对端地址与 CAR 开始，到收到确认、两进程退出，P50 133.5 ms，P95 166 ms。含握手、导入、离线读取，不含准备容器和公网取块。错根、截断、末字节篡改、未授权发送者各 1 次均拒绝。首次实验未授权连接被重置且未收到确认，第二次接收端成功但提前退出丢失回复。增加发送前授权确认和回复后的断连等待，完整复测通过。原始失败记录保存在 transport-first.jsonl、transport-second.jsonl。尚无海外主机参与。

复现时在项目目录准备 Go 环境和旧版实时采集依赖，以下输出名为新实验预留。

```bash
(cd probe && GOOS=linux GOARCH=arm64 CGO_ENABLED=0 go build -o ../.lab-kubo/peer .)
cp .lab-kubo/peer .lab-kubo/push
python3 dagrelay.py pinata < .lab-kubo/checklist > repeat-pinata.jsonl
python3 dagrelay.py dhtpeer < .lab-kubo/checklist > repeat-dht.jsonl
python3 transport.py > repeat-transport.jsonl
python3 live.py 115 | tee repeat-live.jsonl | python3 race.py > repeat-race.jsonl
```

python3 followstats.py 统计已保存的第二轮数据。广告窗口另行并发运行 python3 ads.py 150 direct。

### 两个端点同时获取新币元数据和图片

115 秒窗口共 54 个交易，108 条端点结果。17 个 Four.meme 事件没有直接提供元数据 CID，另有 Pump.fun 2 个和 Flap 1 个没有可用的元数据 CID，保留 20 个未覆盖事件。其余 34 个事件用同一个 T0 同时发给两路，每路独立请求元数据、图片并推送至新建断网容器，按先完成的离线验证计时。此处用本机标准流传输 CAR，未叠加上一节加密传输实验。两路均运行到结束，没有取消慢分支。

|34 笔有元数据 CID 的事件|0.5 s|1 s|3 s|10 s|失败率|成功 P50/P95 ms|
|---|---:|---:|---:|---:|---:|---:|
|Pinata|2|4|22|26|23.5%|1570 / 3650|
|DHT 候选|2|13|22|23|32.4%|817 / 2902|
|双路取先完成|3|13|28|30|11.8%|1133.5 / 3193|

两路都成功 19 笔，仅 Pinata 成功 7 笔，仅 DHT 候选成功 4 笔，均失败 4 笔。3 秒可用率从各自的 64.7% 提升到 82.4%。所有 54 个事件计入时，双路 3 秒可用率 28/54、10 秒 30/54。分平台为 Flap 14/17，Pump.fun 16/17（仅有元数据 CID 的组）。30 笔对应 26 个不同图片根。成功包含 5 笔多块图片。两路的 19 次 DONT_HAVE 均发生于元数据阶段。单端回放 44/44 不能说明事件到达瞬间也有相同可用率。

双路完成的 CAR 合计 9278777 字节，按每笔仅保留最早成功的 CAR 合计 5339802 字节，重复完成多传 3938975 字节。此差值只计成功 CAR，不含元数据和传输封装。后续优先验证只并发元数据、图片按首个成功端请求，遇到明确缺块或慢响应才启用第二路。现有两端可能共享上游，未证明地域独立性。

事后运行 python3 retry.py 复查 19 个失败请求。结果返回时距离原事件 35.18–120.68 秒，11 个成功，6 个仍返回 DONT_HAVE，2 个已能取元数据但图片字段不受支持。最初两路都失败的 4 笔中后来可完成 3 笔，不计入实时成功率。此次 150 秒广告追踪记录 26 个头、191 个唯一 multihash，26 个即时读出的不同图片根中匹配 7 个，均晚于事件 6.02–20.91 秒，未观察到提前信号。基于这轮结果，优先优化事件触发的请求和重试。

07:14:29 UTC 首轮、持续扩样、第二轮及延迟复查合计已记录 167 个唯一图片 CID。扩样进程仍按先前的数量或时间上限执行，非所有声明均已验证图片字节。

### 第三轮 · 07:14–07:16 UTC 双路元数据与按需取图

python3 compare.py 75 将同一订阅的每个事件交替先后分发给两组，在不同进程和连接上执行；python3 pairedstats.py 核对 26 个交易与两组结果。22 个有可用元数据 CID（Pump.fun 12、Flap 10），其余 Four.meme 2、Pump.fun 2。A 双路各自完成图片和 CAR，B 取先返回有效图片 CID 的节点下载，失败时再换端点。

|策略|0.5 / 1 / 3 / 10 秒内成功笔数（分母 22）|失败|成功 P50 / P95 ms|成功 CAR 总字节|
|---|---|---:|---:|---:|
|A 全程双路|0 / 8 / 16 / 17|5/22|1400 / 5684|8712519|
|B 双路元数据、按需取图|0 / 8 / 16 / 17|5/22|1317 / 5929|4689033|

两组均在完全相同的 17 笔完成，CID 一致，其余 5 笔均在元数据阶段失败。计入无元数据 CID 的事件均为 17/26。B 首选 DHT 端点 9 次、Pinata 8 次，均一次取图成功，未触发图片失败切换。B 的成功 CAR 字节少 46.2%，未计失败流量、元数据、握手或重传。逐笔耗时差中位数为 0 ms，不能推断更快或等效。两组可能互相预热，扩样任务也在运行。建议以 B 作为下一轮基线，优先验证元数据短延时重试，保留 A 作为对照。

python3 recover.py 对配对窗口之前的 56 个未解析元数据根事后补查，54 个给出图片 CID、2 个为普通 HTTP。该数据独立存于 recovered.jsonl。07:16:03 UTC 全部窗口按字符串去重共 231 个图片 CID，包含未验证内容的声明。6 个解析回归用例、Python 编译和 Go vet 已通过，回归数据不计入实测。香港原生对照、异地独立挽回量、长期缓存与网络总带宽仍待验证。

<!-- gateway-loop-start -->
## 主动推送持续实验

运行中 · 2026-12-19 16:12:30 UTC。累计 6976 笔创建交易，4853 笔有可处理元数据根，2123 笔未覆盖。下表仅取当前版本已满 10 秒的 4723 笔可处理事件，含未返回及超时。旧版已满 10 秒的可处理事件共 126 笔。

|组别|≤0.5 s|≤1 s|≤3 s|≤10 s|10 秒未完成|成功 P50 / P95 ms|
|---|---:|---:|---:|---:|---:|---:|
|事件主动推送|306|675|2369|3368|1355|2011.5 / 7389|
|即时按需查询|8|781|2130|3151|1572|1834 / 7597|
|择先推送服务|314|973|2679|3493|1230|1600 / 6614|

仅主动组成功 341 笔，仅按需组成功 124 笔，同时成功 3027 笔，其中 CID 不一致 0 笔。
主动组成功 CAR 共 365457388 字节。取完图片到网关确认的 P50 / P95 为 81 / 131 ms。经第二、三轮元数据请求后成功 163 笔。

择先推送成功中，定向取块 2137 笔、常规发现 1356 笔。较即时按需组，3 秒内多完成 549 笔。配对成功时耗时差中位数（按需减择先）为 165 ms。
服务交付 CAR 共 372780437 字节。图片取完至离线 HTTP 校验完成的 P50 / P95 为 82 / 134 ms。

<!-- gateway-loop-end -->

## 常驻网关验证方法与首个窗口

2026-12-18 07:24–07:33 UTC 旧版本共 171 笔交易，126 笔带可处理元数据根，45 笔不在取图分母中。两组各收到 126 条最终结果。下表是该窗口结束后的固定统计。

|组别|≤0.5 s|≤1 s|≤3 s|≤10 s|10 秒未完成|成功 P50 / P95 ms|
|---|---:|---:|---:|---:|---:|---:|
|定向取块|30|52|104|112|14|1020 / 3286|
|即时常规发现|0|59|102|120|6|1012.5 / 5742|

仅定向成功 1 笔，仅常规发现成功 9 笔，同时成功 111 笔。定向组在最短时间窗有优势，但 10 秒内单独覆盖不足。因此 07:33:19 UTC 启动新版，两个取块进程中的首份完整文件触发独立服务推送。每笔最多发起一次服务推送，两条对照仍各自完成，服务若推送失败也保留在分母。动态段在上方，统计仅限已满 10 秒的事件。

- T0 是 WS 客户端接收时间。这个实验验证创建消息到达后多久可以离线取图，不测从首次上传或区块打包到收到消息的时间。Four.meme 等无元数据 CID 的事件仍即时写入事件流。
- 定向组并发向两个指定 Peer 取元数据，失败时按 T0 后约 0.65 s、2 s 再尝试，前一轮未结束会顺延。优先向返回元数据的端点取图，失败再切换。常规发现组是独立 Boxo Bitswap client + DHT 客户端，允许已连接 Peer 响应，不指定供块节点。对照在 T0 即发起查询，实际用户访问并未参与。两组都不对公网再提供，可能共享上游缓存。旧扩样任务也在运行。
- 自定义网关只在容器回环地址提供 GET /ipfs/{CID}，执行 Kubo --offline cat。Kubo 0.43.2 daemon --offline 在无私钥仓库启动时于 daemon.go:555 崩溃，已记录。故本实验没有使用原生 Kubo HTTP daemon。接收端提前取得可信预期根、文件摘要和发送 PeerID，独立 libp2p 加密连接传 CAR。收到后检查根、导入临时仓库、发起 HTTP GET 并核对文件 SHA256，全部通过才确认。单 CAR 最大 4 MiB，支持无路径 raw 或 UnixFS 文件。临时仓库不 pin，累计导入超过 20 MiB 前清理未固定块。就绪记录只表示确认时可读，不能作为永久保存证明。
- 三个接收仓库隔离且不映射宿主端口。服务推送和两组对照采用相同交付方式。服务组复用两组已校验字节，故不能把三组视为独立实验。常规发现也承担同样的实验传输和 HTTP 校验。未测香港生产节点、海外跨机、真实用户等待时间或公网带宽节约。
- python3 test_gateway_loop.py 使用已采集 PNG 检查首次未命中、截断拒绝、摘要不一致不确认、正常推送与重复推送后独立 HTTP 读取。实测通过。服务容器独立读取命令 python3 gateway_read.py 已在新 BSC 图片上验证。Go vet 和 Python 编译通过。循环用 python3 gateway_loop.py 86400 启动，每 30 秒更新上方统计，单次 24 小时。最新更新时间是进程活性检查依据。

## 设计验证快照 · 2026-12-18 07:42:06 UTC 截止

设计见 [DESIGN.md](DESIGN.md)。使用 python3 design_metrics.py 1797579726 重算，按新版接收事件的 T0 截断。158 笔交易中 118 笔有合规 metadata 根（Pump.fun 83、Flap 35），40 笔无可处理根（Four.meme 26、Pump.fun 14）。动态区继续更新，以下数字固定。

|同一批 118 笔|0.5 秒|1 秒|3 秒|10 秒|成功 P50/P95 ms|
|---|---:|---:|---:|---:|---:|
|指定 Peer 双路取块|37|53|99|104|994.5 / 2943|
|常规发现立即拉取|1|65|108|116|889.5 / 3154|
|两条路径先到先推|38|73|111|116|758 / 2869|

服务与常规发现 10 秒成功集合完全一致。服务在 0.5、1、3 秒分别多完成 37、8、3 笔，配对成功耗时差中位数 67 ms。全体 158 笔的服务 10 秒可用率 116/158。服务采用 62 笔定向结果、54 笔常规结果，116 笔共 108 个图片根。两路同时发起，服务复用先完成的文件，实验不测用户真正发起读取的时刻。

### 时间消耗

服务胜出路径的三个阶段 P50/P95 分别为事件至元数据解析 193/1211 ms、解析后至图片取齐 357/1868 ms、图片取齐至网关确认 38/67 ms。累计耗时占比为 39.2%、56.8%、4.0%。单块 100 笔的图片阶段中位数 343.5 ms，多块 16 笔为 1206 ms，大小分布不同。两条路径都取得文件的 104 笔中有 24 笔先拿到 JSON 的路径反而后拿到图片。118 笔中至少一条路径解析出可用图片引用的最早时刻中位数为 178 ms，尚未计 metadata 推送或香港读取时间。

### IPNI 对照

按本地最早观测到的事件时刻，对首次出现于广告观察区间内的根去重，以完整取得广告首段条目的本机时刻比较。数字为“事件前出现 / 匹配 / 观察期内目标总数”。

|输入窗口|唯一广告 multihash|metadata 根|图片根|
|---|---:|---:|---:|
|direct + trialads|1298|6 / 13 / 51|4 / 17 / 47|
|followads|191|0 / 3 / 33|0 / 7 / 25|
|本轮 designads|657|0 / 1 / 21|0 / 4 / 21|

本轮 python3 ads.py 120 direct，首末观测间隔 119.6 秒。公告是事后用已知元数据和图片 multihash 关联。观察窗口边缘、首次出现定义、缺页、未追全链和轮询间隔都会影响结果。不能据此推断 IPNI 实时订阅的上限。

### 多块请求机制验证

probe/batch.go 为独立实验二进制新增批量 WANT_BLOCK，未替换运行中探针。python3 batch_test.py 和 python3 batch_test.py --warm 使用相同 8 个已知的多块图片根，在同一 Pinata 连接上逐块与同层最多 8 块交替先后取回。每次单独取根，按 DAG 顺序重组，校验各 CID，再离线导入 Kubo。计时含取块、进程通信与组装，不含后续离线验证。两轮共 32 次全部通过，配对文件摘要一致。

|回放方式|逐块 P50 ms|批量 P50 ms|批量更快|逐笔节省中位数 ms|
|---|---:|---:|---:|---:|
|无显式预热|886.5|430.5|4/8|229|
|先预取同一文件|247.5|205.5|6/8|62.5|

首轮先后顺序影响明显，逐块先取 P50 1278 ms、后取 246 ms。样本过小且真实上游缓存状态未知，不能将回放数据解释成线上收益。Python 编译、文件解析回归和 Go vet 均通过。

### 分开交付 metadata 与 logo

python3 verify_pair.py 按 Pump.fun / Flap、单块 / 多块各选一笔已成功的事件回放。独立临时网关先接收 metadata CAR，外部进程通过容器内 HTTP 重新读取 JSON，核对 image 指向，再推送图片 CAR，并用两个原始 CID 分别读取比对。4/4 对、8/8 份文件内容一致，包括 8 块的 1681561 字节图片。仅验证功能和引用关系，不计入实时样本，尚未接入常驻服务。原始记录 designpair.jsonl。

## 两阶段主动交付与多块取回 · 2026-12-18

### 固定窗口，07:48:16–07:51:16 UTC

独立实验跟随原 Loop 刚写入的创建事件，T0 仍取原 WS 接收时刻。没有额外订阅发射台。元数据最早一份通过 CID 及 JSON 对象验证后，立即并行进行 metadata 推送与图片查找。两种对象分别通过认证连接送到隔离容器，接收端逐一导入并以离线 HTTP GET 比对整份内容摘要。两项耗时取较晚者，不要求下游等到较晚时刻才用 JSON。两个仓库彼此独立，回执不保证事务原子性或永久保留。

共 36 笔，29 笔带可处理根（Pump.fun 25、Flap 4）。Four.meme 5 笔、Pump.fun 2 笔无可处理根，未纳入下表。全部事件口径为 29/36 在 10 秒内均确认。数据详见 [首轮固定统计](SPLIT_REPORT.md)。

|阶段|≤500 ms|≤1 s|≤3 s|≤10 s|成功 P50 / P95 ms|
|---|---:|---:|---:|---:|---:|
|metadata 独立确认|20|24|28|29|205 / 1877|
|logo 独立确认|12|16|27|29|680 / 3197|
|同事件原网关仅 logo|3|17|27|28|867 / 2570|

29 笔均先确认 metadata，逐笔领先图片 P50 为 218 ms，P95 为 967 ms。16 笔的元数据与图片由不同取块路径完成，不能由此推断不同物理源站。新旧网关均成功的 28 笔中，新组图片更早 24 笔，但 1 秒窗口内旧组多完成 1 笔。两组可能共享上游缓存且连接数不同，不能把差异全部归因于拆分推送。独立进程另对其中 25 笔回读 metadata，检查 image 引用后读取 logo 并复核大小，25/25 通过。剩余 4 笔没有这次额外复读，均有网关内部完整读回确认。

### 多块取图对照为何需要扩样

对 DAG-PB 图片在两个连接上同时向同一 Pinata 端点发送逐块和批量请求；另有常规发现与 DHT 选定端点参与供块。探针从开始请求根计时到完整重建，未计推送。首轮使用旧的平层解析器，共 9 对记录。5 个没有子链接的单块 UnixFS 根在两侧都报 KeyError，1 个 8 块根在两侧都报 not_flat。这 6 个文件由其他路径完成。剩余 3 对有效多块图片双侧摘要相同，批量均更快，逐笔节省中位数 50 ms。只有 3 对，无法确定普遍效果。

改用 batch_file.py 广度优先遍历已验证的 UnixFS 链接，支持单块内嵌数据和多层 DAG，限制批次 8、深度 8、节点访问 64 和 4 MiB 总量。对上述 6 个根用宽度 1、8 分别回放 12 次，全部导入新 Kubo 仓库并离线比对通过，不计作实时成绩。新旧文件分开保存在 split-*.jsonl 和 pipeline-*.jsonl。11 个本地测试通过，包括错误块、目录拒绝、重复引用与离线网关收发。

### 修正后持续实验

07:51:25 UTC 启动 python3 split_loop.py 7200 1000。只处理后续新交易，最长两小时或 1000 笔输入交易，非 1000 个唯一 CID。无新交易约 5 分钟也会退出。定向 metadata 与 logo 分开连接，常规发现仍可供块。双侧探针即使未赢得推送也继续记录。独立复读使用 python3 split_audit.py 7200 pipeline；结果追加至 pipeline-audit.jsonl。每 30 秒更新 [修正后统计](PIPELINE_REPORT.md)。原始 24 小时网关对照仍在运行；新服务是隔离实验，未接入线上节点。

## 从 P2P 提前发现与取块路径验证 · 2026-12-18 UTC

[源码定位、信任边界及复跑](signals/README.md)。本机隔离 Docker，Boxo 0.34.0、kad-dht 0.34.0、go-libipni 0.6.19。未接入生产、未开放端口。按已有采集日志中的同笔交易最早 T0，再按目标 multihash 首次出现去重。logo 以其关联交易 T0 计，仅含已解析根。均为事后匹配，窗口末尾可观察时间较短，历史复用不能排除。

### 已知 CID 的搜索延迟

执行 python3 search_compare.py 107。新增 Pump.fun 18、Flap 7 个 metadata 根，独立内存客户端，初始路由表 12 / 11，交替顺序发送，同一根开始偏差 P95 1 ms。从 GetBlock 开始计时到原始根块哈希验证通过。

|搜索延迟|≤500 ms|≤1 s|≤3 s|≤10 s|失败|P50 / P95 ms|调用搜索|看到记录|
|---|---:|---:|---:|---:|---:|---:|---:|---:|
|默认|17|19|23|25|0|213 / 3004|6|4|
|100 ms|18|20|25|25|0|236 / 2767|25|3|

搜索触发中位 1000 → 101 ms，首记录中位 2189 → 1198 ms，后者仅 4 / 3 个观察值。100 ms 组只有 10/25 更快，配对节省中位 0 ms。调用数约为 4.2 倍，不代表网络 RPC 数。默认组 19/25 在搜索前拿到块。暂不全局调短。两组邻居不同且与其他采集器共享上游，无法证明尾部变化来自该参数。这里未测文件传输或导入。

### 签名广告链

python3 signed_feed.py 105 实际从首次签名头至最后记录 109.36 秒。固定 Pinata 身份，离线校验签名及内容哈希。11 次读取签名头，同一批数据仅看最新广告时 257 个不同摘要，metadata 3/28、logo 3/26。沿 PreviousID 额外取 30 份，共验证 41 份广告、994 个摘要，命中升至 11/28 和 12/26。10 次达到回溯上限仍有缺口，无验签或下载报错。

3 个 metadata 在交易前可见，Flap 领先 5.291、0.373 秒，Pump.fun 领先 1.222 秒。仅看最新广告提前 1 个。1 个 logo 提前 1.406 秒。另 8 个 metadata 和 11 个 logo 在交易后才观察到。此结果来自发布者 HTTP 源。独立 GossipSub 观察未连上主题邻居，6 个引导地址复查中 3 个无可用地址、2 个超时、1 个拒绝，不能评估公告广播提前量。

### Bitswap 入站需求

python3 observe.py 180s 收到 971 条非取消 WANT，850 个不同摘要的首次请求均为 WANT_HAVE。旧版仅记录客户端 tracer 的发送回调，无法据此判断实际出站数量，见后文复测。metadata 命中 8/42，提前 5 个均为 Pump.fun，领先 55–125 ms。logo 命中 8/40，提前 3 个，领先 4–59 ms。首轮使用容器时间，小差值可能落在时钟误差内。与签名广告共同观察的时间窗内，26 个 metadata 和 24 个 logo 中，Bitswap 提前数均为 0，广告分别提前 3、1 个。

独立重启 python3 observe.py 90s 后按宿主机收到日志的时间计算，426 条入站，305 个不同摘要，出站计数存在相同限制。metadata 命中 4/19，1 个提前 160 ms，logo 0/19。宿主接收时间减容器打点 P50 / P95 为 1.94 / 2.59 ms，混合了时钟差与日志传输。两轮观察器无监听地址，未输入目标清单。其他并行抓取器可能间接影响邻居，未记录请求者身份，无法证明独立首发。完整统计运行 python3 signal_metrics.py。Go 构建、go vet 和 11 项既有 Python 测试通过。

### 研究优先级

08:03:55 UTC [持续实验快照](PIPELINE_REPORT.md) 中，207 笔成熟交易有 159 笔可处理。metadata 500 ms 内 125/159，双文件 56/159，同批旧服务仅 logo 30/159。10 秒内新旧均 155/159，独立复读 155/155。双文件成功组从 metadata 到 logo 的间隔中位 391 ms。当前优先优化已连接的供块路径、解析后立即并行拉取图片与推送 metadata。用签名广告做近期来源索引，并以常驻连接为对照，统计是否额外节省首块和完整读取时间。禁止将提前匹配计成预取成功。以上仅本机实验，不代表香港生产或跨区结果。

## P0 实测 · 2026-12-18 08:22–08:27 UTC

本机 Docker、独立临时身份、Kubo v0.43.2、Boxo 0.34.0。没有修改线上节点。复算用 python3 p0_metrics.py，原始记录 p0-*.jsonl。按项目可见历史去重，T0 取最早本机事件，无法证明全球首次出现。并发实验可能互相预热上游。

### 盲预取拿到一个完整的提前样本

python3 p0_ads.py 190 从已验签的 Pinata HTTP 广告取 multihash，只按 raw CIDv1 假设向固定提供者取块，候选队列 16、过期 3 秒、两个连接各至多每秒两次。取块进程不读交易列表。仅保留摘要和时间。必须与后续真实 raw CID 及 metadata 的 image 引用吻合才认定双文件命中。DAG-PB 根即使摘要相同也不能直接当文件。

实际 200.53 秒含收尾。20 次签名头、75 页、18 次回溯未闭合，966 个不同候选，316 个取块校验通过，共 31,661,674 字节有效块载荷。30 个能解析出图片 CID，另有 1 个疑似 JSON 解析错误。窗口内 37 个新 metadata 根，26 个 raw，9 个出现在广告，2 个广告提前，4 个排入实际抓取，2 个验证为匹配的 raw metadata。只有 **1/37** 在 T0 前拿齐两份文件。此例未执行提前推送。

* Flap 交易 0x27b69e96557a88e02632d8033f0f701192d5554ca2f81e7e405774bec8164186，metadata 260 字节，logo 63,782 字节。图片独立取到并验哈希领先 45.145 秒，metadata 解析后可将两份数据关联，领先 41.713 秒。同期交易触发服务在 T0 后 274 ms 确认两份文件。领先时间不能直接换算为用户节省时间。
* python3 p0_block.py 0x27b69e9655 从 PublicNode 和 BNB Chain 两个端点确认区块 140032528 的哈希相同且包含该交易，区块秒级时间戳 1797582206，本机事件 1797582206.314。无法推断精确出块时间或上传时间。
* 31.66 MB 是这一轮总候选载荷。以单例计，约为目标两份文件字节数的 494 倍，不含广告与网络协议开销。当前覆盖率和成本不足以支持生产全量预取。

### 同一批新 metadata 的路径对照

python3 p0_routes.py 140。Pump.fun 17、Flap 9，三路均保留完整结果，按 T0 到哈希与 JSON 对象校验计时，成功组摘要一致。组合列由逐笔最早完成时刻重算。第二定向节点沿用前期 DHT 样本选出的 12D3KooW…55SQ。

|路径|≤500 ms|≤1 s|≤3 s|≤10 s|失败|成功 P50/P95 ms|
|---|---:|---:|---:|---:|---:|---:|
|普通 Boxo|18|25|26|26|0|203 / 722|
|第二定向节点|16|17|17|17|9|176 / 879|
|Pinata|0|3|20|20|6|1093 / 1946|
|两定向取先|16|17|20|20|6|182 / 1946|
|普通加第二节点，或全部取先|18|25|26|26|0|191 / 722|

15 个定向失败均为 DONT_HAVE。三路对普通逐笔节省中位 0.5 ms，13/26 变快。定向各用单连接串行，普通允许 3 个并发任务，Pinata 排队 P95 达 781 ms，结果含队列与初次连接。保留普通路径，当前数据不支持固定只走两条定向链路。

### 同一提供者的会话和批量取图

python3 p0_sessions.py 180。3 个独立 Boxo 客户端只连接 Pinata，不启用内容路由，轮换分组。跟随 pipeline 结果中新出现的 DAG-PB 图片根，原服务已尝试过取图。以下计时从实验读取起至完整文件校验，排除交易发现、排队和推送。8 个新根均三路成功且文件摘要一致，其中 4 个多块。

|多块组|≤500 ms|≤1 s|≤3 s|≤10 s|失败|P50/P95 ms|
|---|---:|---:|---:|---:|---:|---:|
|逐块新会话|0|3|4|4|0|826.5 / 1209|
|同文件复用|1|4|4|4|0|752 / 903|
|复用并同层最多 8 块|2|4|4|4|0|629 / 872|

逐块复用配对节省中位 138.5 ms，复用后增加批量再省 123 ms。批量复用对逐块新建分别省 332、337、63、388 ms。样本小且受上游缓存影响。08:26 启动 python3 p0_follow.py 1200 独立追加 20 分钟，[逐次刷新结果](P0_SESSIONS.md)。

### 预取接入隔离网关后的结果

python3 p0_ads.py 175 --push 实际 180.02 秒。此窗口与盲预取部分重叠，不能相加。18 次 head、68 页、15 次回溯存在缺口，781 个候选，273 个实际取块。筛选可解析、含 name 或 symbol 及图片 CID 的 JSON，按 raw CID 预推，关联图仅支持无路径 raw 根。31 份候选 metadata、20 份关联图片完成 CAR 推送并通过断网 Kubo HTTP 读回校验，无推送错误。总取块载荷 30,452,727 字节。不能据候选数量判断交易覆盖。

同期新 metadata 37 个，29 个 raw。广告命中 7 个，其中 1 个提前，受取样预算限制没有提前取到。实际推送与真实 metadata 匹配 3 个，分别晚于 T0 约 23.394、9.586、20.390 秒。双文件匹配 2 个，均迟到，**提前双推 0/37**。首轮已经提前取到的那一笔发生在本轮启动前，不能算作已提前推送。

python3 p0_hints.py 70 在新签名条目上分 27 批向 Pinata 发出 208 个 WANT_HAVE。全部收到 HAVE，内联块 0，缺失 0。批次响应 P50 / P95 为 789 / 1811 ms。该样本不足以支持靠 WANT_HAVE 低成本筛出小 JSON，未测其他类型节点。

### 确认后被 GC 清除的风险

08:26:57 UTC 持续服务 426 笔可处理，417 笔双文件 10 秒内确认。独立复读通过 417/418，复读包含超时后才确认的样本。失败例的图片确认后约 0.419 秒，后续 CAR 使累计载荷由 20,678,312 字节越过 20 MiB 阈值，约 2.264 秒后复读失败。按写入日志推算，与 GC 时间吻合，未抓到当时的 GC 删除清单。

probe/gateway.go 新增可选保护，默认关闭。实验版临时递归 pin 最近 30 秒的根，最多 128 个、累计 CAR 不超过 8 MiB，GC 后解除，保护到期只在再次回收时删除。python3 p0_gc.py 用已采集的真实图片和 Flap metadata，将阈值缩小到 115300 字节。无保护组两种写入顺序下均丢旧根，保护组两种顺序均在 2 秒后读回两份。触发回收的第二次导入含 HTTP 确认，耗时从 32、33 ms 至 55、51 ms。第一轮过期断言失败，原因是重复写入较小文件没有再次越过阈值。交换顺序后，31 秒后重复写大文件再次触发 GC，过期旧根消失，新根仍可读。短期保护未应用于原运行服务，尚未验证高并发和异常退出清理。

### 复跑

在项目根使用 linux/arm64 Go 环境与本地 Docker，保留原 .lab-kubo/loop，不替换正在运行的二进制。以下构建后按本节命令启动，使用独立新文件保存各组 JSONL，避免覆盖。p0_metrics.py 默认读取本轮文件名。两个 Go 模块 go vet 及原有 11 项 Python 测试通过。

```sh
(cd signals && go build -o ../.lab-kubo/sessions .)
(cd probe && go build -o ../.lab-kubo/hints .)
(cd probe && go build -ldflags '-X main.gcBytes=115300' -o ../.lab-kubo/gc-control .)
(cd probe && go build -ldflags '-X main.gcBytes=115300 -X main.protect=on' -o ../.lab-kubo/gc-recent .)
python3 p0_metrics.py
```

优先在已有连接内复用会话、并行取同层子块，同时保留普通路由。签名广告只作为有限预算的补充信号。若要稳定将发现窗口前移，需要能证明内容与发射台关联的上传端信号，或实测覆盖和时延优于本轮 HTTP 源的新信号。

## P2P 主动推送的判定 · 2026-12-18 UTC

**决策**：在已知 CID 后并行尝试普通发现和定向取块，首份通过校验的完整数据由受控接收器导入。优先上线前验证同一文件的会话复用与同层批量读取。现有公开信号不具备覆盖所有新币的保证。所有实验均为本机 Docker，未连接生产网关，未测海外回香港延迟。

### 未请求的块能否直接写入

[Bitswap 规范](https://specs.ipfs.tech/bitswap-protocol/) 区分请求、块和存在性响应。是否保存还取决于接收实现。[Boxo v0.34.0 客户端](https://github.com/ipfs/boxo/blob/v0.34.0/bitswap/client/client.go#L492-L521) 用 SplitWantedUnwanted 分组，只将 wanted 交给块通知和等待者。[BlockService](https://github.com/ipfs/boxo/blob/v0.34.0/blockservice/blockservice.go#L231-L282) 在 GetBlock 取回后写块存储。

python3 confirm_offer.py 使用两个内部网络容器建立真实 libp2p Bitswap 1.2.0 流，分别测试 1 份真实 PNG 和 5 份已采集 metadata。取自主实验的已知文件，仅做机制验证，不混入新增样本。每次先发完整块，收到客户端处理回调后再等 200 ms 查存储。接收端入口 6/6 收到，无请求、回调中的 wanted 数为零，0/6 已保存。随后调用 GetBlock，发送端见到对应 WANT_HAVE 再回同一块，6/6 进入 wanted，6/6 从本地存储复读字节相同。这里直接使用 Boxo 客户端与 BlockService，未测试每一种 Kubo 配置。证明默认测试路径不能作为可靠的无请求写入接口。可控两端用 CAR、预期根和离线读回确认，或先发送业务通知再由接收方发 WANT。

**计数修正**：此前两次 observe 的客户端 WithTracer 仅能证明入站。[Boxo 客户端发送队列](https://github.com/ipfs/boxo/blob/v0.34.0/bitswap/client/internal/messagequeue/messagequeue.go#L585-L600) 实际使用 MessageSender.SendMsg。新版 signals/wire.go 在 SendMsg 及 SendMessage 入口计数，统计应用层尝试，不含底层重试。正对照上 6 次 GetBlock 均观察到出站请求。旧实验已修正表述。

### 加速能否跨时间、跨平台重复

固定窗口截至 08:29:50 UTC（1797582590），从 gateway-events 中 hybrid 版启动至本轮改动之前。1103 笔交易，690 笔有可处理 metadata 根。未覆盖 Pump.fun 287、Flap 5、Four.meme 121。按 metadata multihash 首次出现保留 638 个，非按成功与否筛选。直接用 done 减 T0 到离线网关读回，逾期、无回执、无可用图片均留在分母。普通组为 Boxo 收到事件后立即拉取并通过同类网关交付。竞速服务复用两条路径的取块结果，独立推送到第三个网关。

|路径|≤500 ms|≤1 s|≤3 s|≤10 s|10 秒未完成|成功 P50/P95 ms|
|---|---:|---:|---:|---:|---:|---:|
|普通|1|290|569|626|12|1053 / 3740|
|仅定向|110|274|553|608|30|1150 / 3565|
|两路竞速|114|351|596|629|9|903 / 3061|

* 同时成功 626 个，CID 分歧 0，逐笔节省中位 133 ms。1 秒内从 45.5% 至 55.0%，62 个由慢变快跨过门槛、1 个反向。按 57 个自然分钟计算，36 个分钟净增、21 个持平、无净减。按时间前后各 319 个分别净增 24、37 个。未去重的 690 笔从 316 到 388。延迟改善在本窗口稳定；共享上游缓存、并行竞争与节点集合差异限制因果外推。
* 10 秒内仅 3 个独立挽回，0 个反向，双侧精确配对符号检验 p=0.25。没有证据确定最终失败率下降。不能把 500 ms 的优势外推为 10 秒的可靠性优势。
* Pump.fun 495 个，1 秒内 267 → 325，3 秒内 462 → 474，10 秒 491 → 491。Flap 143 个，1 秒内 23 → 26，3 秒内 107 → 122，10 秒 135 → 138。**BSC Flap 当前最明确的收益在 3 秒窗口**，15 个改善、0 个反向；1 秒仅净增 3 个。不能外推到没有 metadata 根的 Four.meme。
* 成功样本中普通与竞速的 metadata 阶段中位分别 179 / 183 ms，图片读取阶段 634.5 / 425 ms，交付阶段 57 / 68 ms。各阶段中位数不能直接相加。按延迟优先优化取图。此次没有统计所有落败路径的完整网络流量，不据此判断单位带宽收益。

### 哪个层次的复用有用

[Boxo 新会话](https://github.com/ipfs/boxo/blob/v0.34.0/bitswap/client/internal/session/session.go#L457-L487) 尚无已发现的对端时广播 WANT_HAVE。[会话发送器](https://github.com/ipfs/boxo/blob/v0.34.0/bitswap/client/internal/session/sessionwantsender.go#L534-L556) 可以直接向已选定的对端发 WANT_BLOCK。TCP/libp2p 连接仍在，不代表新会话保留上一次的选择。

* python3 confirm_gateway.py 240。共用已通过隔离网关确认的 metadata，再独立读取其 image。两个独立 Boxo 客户端只连同一 Pinata Peer，按根摘要换组，每组有独立 CAR 接收网关。时间从交易 T0 至图片完成离线 HTTP 复读。48 条 metadata 中 raw 图片 30 个、重复 3 个、不支持 1 个、DAG-PB 14 个。两组均串行接受下一文件，计时含排队，其他实验可能预热上游。
* 14 个根逐块新建和同文件复用加宽度 8 分别在 0.5/1/3/10 秒完成 0/0/8/10 和 0/0/10/11，失败含迟到 4 和 3，成功 P50/P95 为 1859/4846 和 1835/3154 ms。5 个确定单块、7 个确定多块、2 个两组都没读完，未知块数。
* 7 个多块组实际出站含请求消息 43 → 21，子块 WANT_HAVE 15 → 0。3 秒完成 3 → 5，10 秒完成 5 → 6。两组最终都成功的 6 个文件摘要全部相同，逐笔加速 170、506、460、45、1014、2264 ms，中位 483 ms，其中一对两组均超过 10 秒。单次四块文件由先询问再请求共 8 条变为根两条加子块合并一条。证明减少了真实往返，端到端样本尚小。
* p0-long 随上游窗口结束共 27 个 DAG-PB 根，16 个多块独立根，三组全部读完。多块逐块新建、同文件复用、复用加批量 P50 分别 1275、1194、813.5 ms，P95 分别 5903、5455、4601 ms。最后一组对第一组 16/16 更快，配对节省中位 343.5 ms。此处从取图开始，和前述端到端实验存在样本重叠，不相加。
* python3 confirm_sticky.py 175。29 个独立新 metadata，固定单提供者，两条长连接轮换角色。每次新建会话和跨文件持续复用均 22/29 成功，500 ms 内 0，1/3/10 秒均 8/17/22。出站请求消息 51 → 31，WANT_HAVE 29 → 2，但成功配对节省中位为 0 ms。不能把多块图收益套用到独立 metadata。两组各有 7 次明确 DONT_HAVE，仍等到 10 秒超时，串行排队拖累后续请求。
* [Boxo 的耗尽处理](https://github.com/ipfs/boxo/blob/v0.34.0/bitswap/client/internal/session/session.go#L268-L272) 允许重新广播，负响应不必然终止应用请求。python3 confirm_sticky.py 100 --reject 新增 15 个根，两个长会话均成功 11 个，失败 4 个。限单提供者、单键、匹配对端和 CID 的实际 DONT_HAVE 才取消这一支。4 对失败从调用起等待中位由 10002.5 降至 692 ms，成功组均 627 ms。python3 confirm_recheck.py 对先前 5 个失败 CID 事后重试，两组均 5/5 取回。原因可能是传播、缓存或后端变化，不能据此设置永久负缓存。多路径服务必须让其他提供者继续取块，不能据单个否定答复判定全网缺失。

### 是否值得依赖未知 CID 信号

按 [DHT 规范](https://specs.ipfs.tech/routing/kad-dht/) 的 ADD_PROVIDER 和 GET_PROVIDERS，记录按 multihash 定位，不提供全局订阅。[IPNI 文档](https://docs.ipfs.tech/concepts/ipni/) 区分了公告、广告和查询索引，广告列出的 multihash 还缺 CID 编解码与代币绑定。这次验证的是特定发布者 HTTP 链头及本机邻居能看到的请求。

* python3 signed_feed.py 300 --persistent 复用 HTTPS 连接，最多 4 请求/秒，实际观察 299 秒，225 次签名头、247 页、2 次未闭合回溯，3792 个不同摘要。首次出现的 48 个 metadata 命中 25 个，仅 2 个提前。其中 Flap 提前 4.908 秒（两个公共 RPC 均核实区块 140033811 和交易归属），Pump.fun 提前 185.671 秒（Qm 根）。47 个 logo 命中 42 个，5 个提前。与实际网关确认对齐后，25 个匹配 metadata 中有 23 个在网关读回后才出现，差值中位为晚 11.801 秒；41 个可配对图片中 34 个更晚，中位晚 12.029 秒。标签匹配不等于文件，旧内容重用、链头缓存和观察窗口截断均可能影响结果。
* python3 observe.py 240s 经发送队列复测。2327 条非取消入站请求，1963 个不同 multihash 的首次消息均为 WANT_HAVE，观察器出站计数 0。按宿主机收到时间，41 个 metadata 命中 11 个，6 个提前 4–316 ms；40 个 logo 命中 8 个，2 个提前 54、240 ms。没有提前超过 500 ms 的样本。共同时窗合并两种信号后，41 个 metadata 仅 2 个提前超过 500 ms。该阈值是研究分档，未假定 500 ms 一定能读完文件。实验网络的其他客户端可能间接影响入站观察，不能推断全网覆盖率。

### 完整运行窗口与复核

08:35:27 UTC [双文件实验](PIPELINE_REPORT.md) 满 1000 笔创建交易，521 笔有可处理的 metadata，479 笔无根或路径不支持。metadata 全部在 10 秒内确认，双文件在 500 ms、1、3、10 秒分别确认 126、316、483、509 笔，12 笔未能在 10 秒内确认。成功 P50/P95 728/3006 ms。独立复读覆盖含迟到的 510 笔，通过 509 笔，前述 GC 失败保留。这里是交易分母，不能计成 1000 个唯一 CID。

原始 confirm-*.jsonl 留在本机。python3 confirm_stats.py 复算窗口、配对、按分钟方向、时间差与消息；符号检验仅作描述，未假定网络负载在各次请求间独立。signals 下同一源码可分别构建至 .lab-kubo/wire、.lab-kubo/offer、.lab-kubo/sticky 和 .lab-kubo/reject，分别供 observe/confirm_gateway、confirm_offer、confirm_sticky 两种模式使用。sticky 运行期间随后增加了独立 failfast 选项，普通会话逻辑保留。使用项目 Go 环境 GOOS=linux GOARCH=arm64 CGO_ENABLED=0，go vet、构建与原有 11 项 Python 测试通过。研究用新接收器、计数与取消策略均未替换运行中的原网关。

## 发射台通知与定向存储连接 · 2026-12-18 08:45–08:57 UTC

**可用信号分三层**。发射时订阅公开创建事件；已知 CID 后并行向匹配的网关和提供者请求；发射前的精确文件通知需要上传账户参与。未发现 Flap、Four.meme 或 Pump.fun 公开承诺向任意订阅者广播上传前后所有图片的接口。该判断限于本次核查范围。

### 发射台

* [Flap TokenCreated](https://docs.flap.sh/flap/developers/wallet-and-terminal-and-bot-developers/parse-token-meta) 给出 metadata。按 [Flap 上传和网关文档](https://docs.flap.sh/en/flap/v2/developers/flap-infrastructures/flap-ipfs-gateway)，其上传服务先 pin 图片和 JSON，并预热 CDN，专用地址 https://flap.mypinata.cloud/ipfs/ 。5 笔实时新根从 WS 到该网关元数据哈希通过 5/5，中位 376 ms。4 个 raw 图片完整校验，中位 740 ms，第 5 个为 DAG-PB，HTTP 试验未校验，交给 Bitswap。Pinata 定向连接 4/5 读完，中位 1843 ms。双方都读完的 3 个，HTTPS 分别 723、969、710 ms，直连 1749、1703、1937 ms。各组是独立请求，直连受共享串行连接和其他事件排队影响，不能视作纯传输性能。优先将专用网关列入竞速。
* [Four.meme TokenCreate](https://github.com/four-meme-community/fourmeme-docs/blob/main/docs/create-guide.md) 返回 requestId 和 token。[平台查询文档](https://github.com/four-meme-community/fourmeme-docs/blob/main/docs/integration-guide.md) 列出 getById 和 get/v2 两条路径。单独按地址查询的 4 笔，图片 URL 中位 1698.5 ms，CDN 整体收到 image/* 响应中位 1831.5 ms。另一窗口对同一条 BSC 日志同时启动两条查询，按 0、400、1000、2000、4000 ms 重试。5 对请求 ID 路径中位 173 ms，地址路径 2151 ms，逐笔领先中位 1969 ms，5/5 图片 URL 完全相同。该差值含轮询节奏。ID 首次返回时 5 个都尚未核实地址，只适合预取。另用 BSC 成功交易回执重新解码，5/5 此后已绑定相同地址且 URL 一致，CDN 5/5 有图片响应。回放仅作绑定验证。首轮脚本导入 live 时意外先运行了原采集器，已加 main 保护，统计只取含 by_id 的记录。
* [PumpDev](https://pumpdev.io/data-api) 与 [PumpPortal](https://pumpportal.fun/data-api/real-time) 都有 subscribeNewToken，是第三方来源。100 秒侧录 PumpDev 40 个不同 mint，排除 4 条池相关消息，36 个含 bondingCurveKey 和 URI，0 条顶层图片字段。同期现有 PumpPortal 收到 11 个，全部在 36 个内，11 个共同 mint 的 URI 去查询参数后一致，PumpDev 11/11 更早，中位领先 151 ms。用 [Solana getMultipleAccounts](https://solana.com/docs/rpc/http/getmultipleaccounts) 的 finalized 结果核实，36/36 为已初始化 mint，链上 tokenMetadata URI 全部匹配。未独立验证每笔交易所属发射程序，不保证任一来源长期覆盖。建议双源按 mint 和交易签名去重。命令 platform_ws.py 秒数 --events 仅输出无路径且 CID 合规的候选事件，不自动改写网关输入。
* [Birdeye 新上币 WS](https://docs.birdeye.so/docs/subscribe_token_new_listing) 支持发射来源筛选，[Bitquery Four.meme](https://docs.bitquery.io/docs/blockchain/BSC/four-meme-mempool-API) 有待打包事件订阅。本轮未接入，不能据文档判断是否早于现有路径或能直接拿到图。

### 存储提供者

[Pinata Webhooks](https://docs.pinata.cloud/account-management/webhooks) 针对配置账户的上传、删除等事件；[Filebase 通知](https://docs.filebase.com/ipfs-pinning/event-notifications) 由账户配置 bucket 的 pin.created、pin.completed 等事件，完成事件示例含 CID。可向平台申请授权转发，接收方验签后按事件去重，收到创建先试取、完成时补取。只持有 CID 或连接公开节点不会获得他人账户的通知。本轮没有配置任何账户或调用写入接口。

通过 IPNI Provider 记录及 _dnsaddr TXT 交叉核对，在隔离容器中按固定 Peer ID 建立 Bitswap 1.2.0 连接。以下是本次实际使用的 WSS 地址，未修改 Kubo Peering 配置。

```
/dns4/bitswap-v3.pinata.cloud/tcp/443/wss/p2p/Qmdv6yNikmUWUWXufLJLRNkv6Y9sY5cmgeX5RVWA4WNMz4
/dns4/bitswap.filebase.io/tcp/443/wss/p2p/12D3KooWGtYkBAaqJMJEmywMxaCiNP7LCEFUAFiLEBASe232c2VH
```

* 165 秒实时跟随，Pump.fun 18 个独立 metadata，Pinata 双文件完整 17/18，中位 1628 ms；Filebase 1/18，807 ms，恰好补到 Pinata 明确否定的那一笔。该笔 metadata 来自 ipfs.io URL，图片是 myfilebase.com 子域；普通发现也已在 532 ms 确认。另 5 个 Flap 上 Filebase 0/5。Filebase 其余 22 个均 DONT_HAVE。这里统计取完两文件的时间，不含推送。仅表示两条定向路径互补。
* 历史诊断中，11 个 ipfs.filebase.io URL 的 metadata 在 Filebase HTTP 网关全部 200 且哈希一致，两个厂商的 Bitswap 均 0/11，原 DHT 候选 11/11；对应 11 张图 Pinata 11/11，Filebase Bitswap 0/11。Filebase TCP/4001、QUIC/4001 也对前两根返回明确否定。已知两家都在 IPNI 宣告的一张 94877 字节图片，两家和 DHT 候选均返回同一摘要。网关主机名不能单独作为原始存储归属证据。
* 通过 [IPNI Filebase Provider](https://cid.contact/providers/12D3KooWGtYkBAaqJMJEmywMxaCiNP7LCEFUAFiLEBASe232c2VH) 获得发布者，在 https://provider.filebase.io/ipni/v1/ad/head 实测 26 秒 32 次签名头，仅 1 个不同头，验签并按 CID 校验该广告及 5 个条目。初版只支持 DAG-JSON 而解析失败，持久连接也曾遗漏 URL 前缀。现按 CID 处理 DAG-CBOR 条目并保留完整路径。验证的是公开轮询能力，未证明具备低延迟推送能力。

### 追加实时验证和复跑

Four.meme 的 100 秒 CDN 复测窗口没有新事件。随后 python3 four_pair.py 95 2 收到两笔，分别在 348 / 452 ms 下载到完整 image/* 响应，地址查询此时尚未成功。两笔后续都确认地址且 URL 相同。两次实测共 7 个配对 URL，7/7 按 ID 查询更早；仅后两笔具备该路径实时下载耗时。不能把 HTTP 响应视作 IPFS CID 证明。PumpDev 的独立 --events 模式另跑 34 秒，输出 12 条可消费的 IPFS 事件。

从项目根使用原 Docker 环境。probe 模块编译为 .lab-kubo/platform，signals 编译为 .lab-kubo/filebase。Go vet、编译及 11 项既有 Python 测试通过。命令 vendor_probe.py、vendor_control.py 为历史连通与供块检查，platform_live.py 165 跟随已有 gateway-events，使用项目 websockets 依赖运行 platform_ws.py 100、four_pair.py 95 2。vendor_solana.py、vendor_four_replay.py 分别独立核实 mint 与 BSC 回执，signed_feed.py 26 --filebase --persistent 验证发布者，vendor_stats.py 复核本机 vendor-*.jsonl。均在本机隔离测试，没有改动生产节点、订阅付费推送或发布外部通知。

## 发射台信号到双文件离线可读 · 2026-12-18 09:00:25–09:03:20 UTC

### 实测与决策

本机 Docker 隔离网络。沿用 gateway-events 中的 PumpPortal 和 Flap，新增独立 PumpDev，按链和代币地址首条可用 CID 触发。分别对 metadata 和图片竞速，普通 Boxo、前期定向 Peer、Pinata、Filebase 并行，Flap 额外走专属网关。每个文件按原始 CID 校验并重建 CAR，两个隔离接收器各自通过断网 Kubo HTTP 读回后确认。允许图片读取与 metadata 推送重叠。没有更改生产或原网关。计时从本实验首次收到可处理根到两个 ACK 中较晚者。下表仅含可处理事件，不能外推至所有新币。

|样本|数量|≤500 ms|≤1 s|≤3 s|≤10 s|未完成|成功 P50 / P95 ms|
|---|---:|---:|---:|---:|---:|---:|---:|
|全部双文件|73|23|58|71|73|0|645 / 2195|
|仅 metadata|73|67|71|73|73|0|211 / 647|
|PumpDev 独有双文件|38|21|30|37|38|0|446 / 2266|
|双方都收到的 Pump.fun|23|1|18|22|23|0|782 / 2078|
|Flap|12|1|10|12|12|0|772 / 2195|

73 个代币对应 61 个独立图片根。另一个进程在双 ACK 后中位 754 ms 复读，73/73 图片引用、路径与图片字节摘要一致。PumpDev 的 61 个 mint 均通过 [Solana getMultipleAccounts](https://solana.com/docs/rpc/http/getmultipleaccounts) 的 finalized 初始化状态及链上 metadata CID 核对。原有采集流在该窗口另有 Pump.fun 2 笔、Flap 2 笔无有效根及 Four.meme 6 笔，未计入此表。PumpDev 在入口只保留有效无路径 CID，无法从该日志估算其全部创建事件覆盖率。

### 与原网关逐笔对比

相同交易且相同 metadata 的 35 个目标，原服务交付图片，新服务要求两份文件都可读。以新服务首次收到信号为共同起点。

|服务|≤500 ms|≤1 s|≤3 s|≤10 s|未完成|成功 P50 / P95 ms|
|---|---:|---:|---:|---:|---:|---:|
|原竞速网关|1|14|32|35|0|1084 / 4151|
|平台分流及分阶段竞速|2|28|34|35|0|782 / 2195|

共同起点 35/35 新服务先完成，配对中位提前 323 ms。各自从本服务收到事件开始，新服务 27/35 用时更短，配对节省中位 205 ms，另 8 个更慢。两组共享网络且先后发起，可能互相影响缓存。实验同时改变了触发源、连接池与取块策略，无法把全部收益归因于某一种协议。10 秒均成功，不能据此声称最终失败率改善。

[PumpDev](https://pumpdev.io/data-api) 对 [PumpPortal](https://pumpportal.fun/data-api/real-time) 共同的 23 笔全部先到，领先中位 154 ms，交易签名与 CID 无冲突。独立 100 秒使用 [Solana logsSubscribe](https://solana.com/docs/rpc/websocket/logssubscribe) 的 processed 模式，按 [Pump 程序 IDL](https://github.com/pump-fun/pump-public-docs/blob/main/idl/pump.json) 解码 CreateEvent，仅统计成功交易及程序栈匹配项。31301 个通知中 78 条创建记录按 mint 和签名去重为 40 笔，32 个具备可处理根。PumpDev 覆盖 32/32，30 个先于本机公用 RPC，配对中位领先 79 ms。PumpPortal 15/32。直订在此窗口没有补到新根，适合做独立核对和故障后备。processed 存在回滚风险。

### 路径选择与成本

图片优先返回次数，普通发现 26、定向 Peer 25、Pinata 15、Flap 专属 7、Filebase 0。普通组单独取回 2 个其他路径没取到的图片。Flap 专属 12 个 metadata 全部可读，图片 11/12，7 次图片率先返回，领先次快路径中位 204 ms。另一个 4 块 DAG-PB 根请求 format=raw 时校验未通过。复查发现实际返回的是完整 552975 字节 PNG，其 SHA256 与 Pinata 重建文件完全一致，但不等于 DAG 根块哈希。已将默认专属 HTTP 加速限制为 raw 根，其他根保留 Bitswap。复现本轮原策略可加 --probe-dag。

两份 CAR 交付共 11264029 字节；完整成功路径的文件有效载荷共 29131134 字节，各路慢响应也继续采集，未计失败分支或协议开销。Filebase 在 73 个目标中仅 1 份 metadata 和 4 张图取到，均未优先返回。下一版宜把它降级为有指示时或主路径慢时启动的后备，需另测延迟与带宽。单次窗口不足以永久排除该提供者。

### Four.meme 的可用性口径

独立 190 秒窗口，按相同 TokenCreate 启动 requestId 与地址两路，均下载同一 CDN 图片。7/7 两路 URL 及字节 SHA256 一致。按 ID 预取完成 P50 / P95 为 268 / 365 ms，7/7 在 500 ms 内完成；地址查询后取图为 2210 / 2395 ms，7/7 在 3 秒内完成。首次 ID 响应均尚未绑定 token。若要求等地址接口核实再展示，按两者较晚者计算为 2145 / 2155 ms，逐笔节省中位 67 ms。不能把约 2 秒的提前下载直接算成可安全展示的提升。独立核查 BSC 成功回执、合约和事件签名、token、requestId 与 API 返回 id 和 URL，7/7 一致。其中 2 笔实时关联中位 454 ms，其余 5 笔为历史复查。可以继续验证以链上 requestId 关联替代等待地址索引。

### 复核方式与限制

主实验结束时 Python 3.9 的子进程 stdout 与读线程并发关闭出现异常。所有已派发的 73 个任务均完成并复读，无法排除窗口末端漏收。现已等待采集线程退出、检查退出码再关闭；修复后独立 18 秒复测 8/8 完成，退出码 0，不混入主样本。原有 11 个测试及新增脚本语法检查通过。

使用已有实验环境，PYTHONPATH 指向 .lab-kubo/lib。platform_race.py 175 输出 next-ipfs.jsonl，platform_audit.py next-ipfs.jsonl 独立复读。pump_chain.py 100、four_pair.py 190 12 --both、four_binding.py 55 分别记录 next-chain、next-four、next-binding；platform_finality.py next 在采集后核对。原始 next-*.jsonl 在本机，python3 platform_metrics.py 可复算。主实验未部署跨地域节点。

## 2026-12-18 在线双 Kubo 的旁路首访 A/B

两台本机 Docker 容器，均嵌入 Kubo v0.43.2 在线核心和原生 Gateway，独立内存仓库和 Peer ID，DHT client，禁用 mDNS 与 Provide，只监听容器内回环，未开放管理端口。A 和 B 表示每张图的处理方式。按图片 multihash 再取 SHA-256，用两个不同的位决定哪台接收 CAR 及两台共同的访问延迟，减轻固定节点邻居质量差异。每轮同一图片只做一次首访对比。没有修改生产节点。

PumpDev、现有 PumpPortal 与 Flap 事件按链及 token 去重。两端共用已解析的图片 CID，排除目录、非 IPFS 等不能生成请求的情况。先给两台排定同一时刻 GET /ipfs/{CID}，再由独立旁路并发尝试常驻指定 Peer、Pinata Bitswap、普通 DHT 路径和适用时的 Flap raw 网关。仅向 B 发送首份通过根、分块哈希及文件解析检查的 CAR。旁路失败时两端照常下载。现有采集服务可能也会访问相同上游，双方共享本机出口。独立仓库隔离本地缓存，无法完全隔离公网缓存。

计时从各自 HTTP GET 到读完响应并计算 SHA-256，限 10 秒、4 MiB。成功要求 200、image/*、非空、读完且有旁路摘要时须匹配。另列共同成功的字节一致性。首字节取首次读到正文的时刻，首轮向下取整到毫秒。事件口径包括元数据、预设等待与 HTTP，仅以可请求的唯一图片为分母，不能代表全平台覆盖率。P50 为中位数，P95 为最近秩，均只统计成功。窗口计数包含所有排定请求。这里测量网关传输，未测浏览器解码、渲染或香港跨区网络。

源码路径见 abnode/main.go。首轮直接调用 Kubo Blocks.AddBlocks。Boxo v0.43.0 的 blockservice/blockservice.go 在 PutMany 后调用 exchange.NotifyNewBlocks，bitswap/client/client.go 将块发布给已等待的会话。因此已经发出的 GET 也有机会受益。导入与响应接近只是时间关联，不能排除原生网络同时返回。复测用标准 multipart 请求调用 Kubo CommandsOption 的 /api/v0/dag/import 处理器，禁用 pin 和 fast provide，处理器仅在进程内调用。实验旁路经容器 stdin 传输，未包含实际跨机 RPC 成本。

### 首轮直接写入 BlockService

09:09:20 UTC 起采集 150 秒，64 个不同 token，7 个重复图片、1 个无法直接使用的图片地址，56 对进入测试，Pump.fun 51、Flap 5。两台物理节点轮流接收，分别胜 20/22、31/34。两边开请求的时间差 P95 为 1 ms。A 的根预命中 0/56，B 为 18/56。55 份 CAR 共 10,037,875 字节，其中 8 份多块，9 次导入前已有根。首份有效文件来自 dhtpeer 38、DHT 9、Pinata 7、Flap 1。这里统计胜出路径，未计输掉的并发下载与编码开销。

| 知道图片 CID 后 | 对数 | A 完整 GET P50/P95 ms | B 完整 GET P50/P95 ms | B 更快 | A 在 0.5/1/3/10 秒内完成 | B 在相同窗口完成 |
|---|---:|---:|---:|---:|---|---|
| 50 ms | 33 | 636 / 2420 | 191 / 1113 | 28 | 13 / 27 / 31 / 32 | 24 / 29 / 31 / 32 |
| 1000 ms | 23 | 683 / 4999 | 0.58 / 1389 | 23 | 6 / 15 / 21 / 23 | 20 / 21 / 23 / 23 |
| 合计 | 56 | 664 / 4999 | 140 / 1389 | 51 | 19 / 42 / 52 / 55 | 44 / 50 / 54 / 55 |

55 对共同成功，摘要全部与旁路一致。逐对节省中位数 506 ms，4 对 B 更慢。两端各失败 1/56，同一 GIF 在 10 秒内未读完，旁路两条路径报 size，一条超时。两端首字节 P50/P95 分别为 663/3517 与 139/1388 ms。从事件接收起算到完整返回，A 为 1524/6218 ms，窗口计数 0/19/51/55，B 为 1118/2940 ms，窗口计数 15/25/53/55。28 次 B 冷请求发出后才开始导入且导入时根仍缺失，响应结束减导入结束 P50/P95 为 0/1 ms，其中 26 次 B 更快。

### 复测标准 dag/import

09:11:59 UTC 起采集 100 秒，43 个 token，去掉 3 个重复图片。40 对包括 Pump.fun 36、Flap 4。两节点作为 B 时分别胜 18/23、10/17。排定 GET 的实际启动偏差 P95 为 1 ms。A 根命中 0/40，B 为 15/40。40 份 CAR 共 10,203,693 字节，9 份多块，9 次写入前已存在根。首份有效文件来自 dhtpeer 27、DHT 6、Pinata 6、Flap 1。40 对均在 10 秒内成功且摘要一致，B 在首访结束后以 Offline(true) 和 FetchBlocks(false) 复读完整文件，40/40 与旁路一致。再次 GET 两端热读 P50 分别为 0.39 和 0.38 ms。

| 知道图片 CID 后 | 对数 | A 完整 GET P50/P95 ms | B 完整 GET P50/P95 ms | B 更快 | A 在 0.5/1/3/10 秒内完成 | B 在相同窗口完成 |
|---|---:|---:|---:|---:|---|---|
| 50 ms | 23 | 1077 / 3389 | 982 / 5086 | 12 | 4 / 10 / 21 / 23 | 5 / 13 / 19 / 23 |
| 1000 ms | 17 | 698 / 2433 | 0.52 / 2198 | 16 | 7 / 12 / 17 / 17 | 15 / 15 / 17 / 17 |
| 合计 | 40 | 830 / 2805 | 548 / 3398 | 28 | 11 / 22 / 38 / 40 | 20 / 28 / 36 / 40 |

50 ms 组逐对节省中位数只有 0.45 ms，尾延迟反而升高。16 次在途冷写入后，GET 结束减导入结束 P50/P95 为 682/4511 ms。全组首字节 A 为 830/2444 ms，B 为 548/2303 ms。事件至完整返回 A 为 1711/3802 ms，窗口计数 0/7/34/40，B 为 1203/4051 ms，窗口计数 0/7/32/40。

Kubo v0.43.2 的 core/commands/dag/import.go 在第 46 行附近显式设置 Offline(true)，core/coreapi/coreapi.go 第 247 行起使用离线 exchange 重新创建 BlockService。写入本地缓存能帮助后来的请求，对已发起的在线 Bitswap 请求不能依赖这条路径通知。相对地，core/commands/block.go 的 block/put 调用 core/coreapi/block.go 中 BlockAPI.Put，经过在线 api.blocks.AddBlock。第三轮保留同样的 CAR 校验，逐块按原 CID 的 codec 和版本写入，子块优先、根最后，每次核对 RPC 返回 CID 和字节数。

### 复现与审计

在 ipfs-relay-lab 下使用现有实验环境、运行中的 gateway-events.jsonl 采集和本地 .lab-kubo/platform、.lab-kubo/loop。每轮等待进程结束后再开始下一轮，日志使用新文件名以保留本次证据。ab-live 的首版首字节精度为整数毫秒，当前版保留小数。ab_wakeup 仅用于机制复查，回放已采到的真实历史图片，不计入新增样本。

```sh
export PATH="$PWD/.lab-kubo/go/bin:$PATH"
export GOPATH="$PWD/.lab-kubo/gopath" GOCACHE="$PWD/.lab-kubo/cache"
export PYTHONPATH="$PWD/.lab-kubo/lib"
(cd abnode && GOOS=linux GOARCH=arm64 CGO_ENABLED=0 go build -o ../.lab-kubo/abnode .)
python3 gateway_ab.py 150 --direct > repeat-direct.jsonl
python3 gateway_ab.py 100 > repeat-import.jsonl
python3 gateway_ab.py 105 --put > repeat-put.jsonl
python3 ab_wakeup.py repeat-import.jsonl 12 > repeat-wakeup.jsonl
python3 ab_wakeup.py repeat-wakeup.jsonl
python3 ab_metrics.py repeat-direct.jsonl repeat-import.jsonl repeat-put.jsonl
python3 ab_view.py repeat-put.jsonl repeat-import.jsonl repeat-direct.jsonl > repeat.html
```

本次实时原始文件依次是 ab-live.jsonl、ab-rpc.jsonl、ab-put.jsonl，机制复查为 ab-wakeup.jsonl。运行 python3 ab_metrics.py ab-live.jsonl ab-rpc.jsonl ab-put.jsonl 可复算。ab-comparison.html 可离线展开查看每张图的 CID、耗时、写入路径和根命中。测试容器退出即回收，不需要持久化节点身份。

### 在线 block/put 与普通节点的实测

09:13:47 UTC 起 105 秒，47 个 token，去掉 5 个重复图片。42 对中 Pump.fun 39、Flap 3。两台物理节点作为 B 时分别胜 22/23、18/19，GET 启动绝对偏差 P95 为 1 ms。A 根命中 0/42，B 为 19/42。42 份 CAR 共 8,164,018 字节，10 份多块。7 次写入前已有根。首份有效文件来自 dhtpeer 19、DHT 11、Pinata 9、Flap 3。42 对 HTTP 均成功，两端 SHA-256 都与旁路一致。B 禁止网络取块后完整复读 42/42 一致。热缓存再次 GET 的 P50/P95 分别为 A 0.42/0.85 ms、B 0.39/0.78 ms。

| 知道图片 CID 后 | 对数 | A 完整 GET P50/P95 ms | B 完整 GET P50/P95 ms | B 更快 | A 在 0.5/1/3/10 秒内完成 | B 在相同窗口完成 |
|---|---:|---:|---:|---:|---|---|
| 50 ms | 19 | 518 / 2732 | 194 / 1185 | 18 | 9 / 14 / 19 / 19 | 13 / 17 / 19 / 19 |
| 1000 ms | 23 | 554 / 1986 | 0.46 / 1156 | 22 | 8 / 18 / 22 / 23 | 19 / 20 / 23 / 23 |
| 合计 | 42 | 552 / 1986 | 43 / 1156 | 40 | 17 / 32 / 41 / 42 | 32 / 37 / 42 / 42 |

配对节省中位数 402 ms。首字节 P50/P95 为 A 552/1986、B 43/1053 ms。事件至完整响应 A 1574/2951 ms，窗口计数 2/14/40/42，B 1158/2409 ms，窗口计数 9/16/41/42。16 次在途冷写入后，响应结束减写入结束 P50/P95 为 0/1 ms，15 次 B 更快。两端均未出现 10 秒失败，无法判断失败率变化。

### 同一份内容对比两种写入方式

ab_wakeup.py 从第二轮选取前 12 张由指定 Peer 或 Pinata 取得的单块真实图片，重新获取、验证，另起两个空仓库的在线节点，交替分配写入接口。在共同 GET 后约 100 ms 写入同一份数据。12 对在写入前都还缺根，24 次返回均与原摘要一致。两端实际写入偏移中位数都是 100 ms。block/put 在 12/12 对中更快，GET P50/P95 为 101/106 ms，dag/import 为 694/2257 ms。写完至响应结束分别为 0.5/1 ms 和 593/2156 ms。该试验控制了内容和写入时机，不计预先获取时间，仅用于解释在途请求。

结论是优先实现独立旁路，通过私有本地连接向未改源码的在线 Kubo 逐块 block/put，保留原 CID 和普通网关自然回源。dag/import 可用于提前预热。此次调用的是真实 Kubo 处理器，尚需在独立香港测试机测量外部 RPC、落盘、并发和多块写入的开销，按真实访问延迟分布扩样至 1000 个新 CID。应另统计竞速产生的全部带宽和大图策略。三轮采样时段不同，不能直接以各轮中位数相减估计接口收益。12 项 Python 测试及 Go 编译和 vet 通过。

## 2026-12-18 工程化第一轮 · 独立 Go 进程与 LevelDB

语言栈决定采用 Go 1.26.12 编写旁路常驻数据处理进程，复用已验证的 go-cid、go-car/v2、Boxo 与现有 Go libp2p 探针。Python 保留采集调度、实验分组与指标复算。选择依据是已有可复用代码、协议库和部署方式，未做语言间性能排名。

本轮将原来在节点进程内执行的写入拆至 abnode/cmd/sidecar。两端均在本机 Docker 中采用 Kubo v0.43.2 在线核心、独立 LevelDB 容器可写层、回环 Gateway，关闭 Provide 和 mDNS。节点身份与配置仍在内存。固定 A 原生，固定 B 通过 docker exec 运行独立 Go 进程，使用 HTTP over Unix socket，仅允许 block/put，不开放管理端口。服务器是嵌入式 Kubo 的官方命令处理器。磁盘写入由 LevelDB 和系统缓存管理，未验证掉电持久性。固定分组可能受两台节点的邻居差异影响。

依据 README 的构建命令执行 python3 gateway_ab.py 95 --external，09:22:44 UTC 开始。原始数据 disk-live.jsonl，可通过 python3 ab_metrics.py disk-live.jsonl 复算。延续首访实验的 50/1000 ms 请求时机、4 MiB 限额、10 秒超时和成功标准，保留失败在分母。handoff_ms 从 Python 提交 CAR 开始，包含 JSON/base64、Docker 标准流、排队、Go 校验、串行写块和返回回执。rpc_ms 从校验结束到最后一个块回执检查完成。两者均不含公网取图。

Go vet 和 Linux arm64 测试二进制通过。校验用例覆盖子块优先、错根、损坏、缺块、多余块、缺根、超限。另在无网络且无 socket 的容器回放真实历史单块，两个正确帧均返回连接错误，篡改帧返回完整性错误，三次写入数均为零，见 disk-negative.jsonl。这些不参与实时统计。

### 首轮实测结果

47 个不同 token，去重图片 8 条、未得到可直接读取的根 3 条，进入 A/B 共 36 张，Pump.fun 30、Flap 6。双端启动偏差 P95 为 1 ms。原生 A 根命中 0，旁路 B 为 11。36 对均在 GET 发起后 10 秒内完整返回且两端摘要一致。B 在 36 对中都先返回，其中 1 对旁路未送达，差异不能全部归功于旁路。逐对节省中位数 442 ms。

| 访问时机 | 张数 | A GET P50/P95 ms | B GET P50/P95 ms | A 在 0.5/1/3/10 秒内返回 | B 在相同窗口返回 |
|---|---:|---:|---:|---|---|
| CID 后 50 ms | 23 | 660 / 2458 | 190 / 596 | 7/16/23/23 | 21/23/23/23 |
| CID 后 1 s | 13 | 486 / 9277 | 0.90 / 6731 | 7/9/12/13 | 12/12/12/13 |
| 合计 | 36 | 654 / 2959 | 150 / 954 | 14/25/35/36 | 33/35/35/36 |

从事件起算 A 的 P50/P95 为 1468/3928 ms，窗口计数 0/11/31/35，B 为 946/2173 ms，计数 12/18/35/36。首字节 A 为 654/2959 ms，B 为 150/954 ms。热读 P50 分别为 0.37 和 0.41 ms。

35/36 取得完整 CAR 并成功推送，合计 5,441,820 字节，不含竞速未胜出的下载和传输封装。35/35 写入回执块数与 CAR 一致，B 离线复读摘要和 CAR 重建文件一致。胜出路径为 dhtpeer 17、DHT 8、Pinata 7、Flap 3。剩余 1 张为 3,242,900 字节 PNG，指定 Peer 返回 DONT_HAVE、Pinata 批取不完整、DHT 超时，未进入写入进程。B 自然回源用时 6731 ms，离线复读与两端 GET 一致。没有证据表明 GET 失败率改善。

写入 RPC 的 P50/P95 为 1.60/4.74 ms，交接全程为 14.91/21.50 ms。30 份单块分别为 1.53/2.64 和 14.81/17.56 ms，5 份多块为 4.21/5.27 和 20.62/23.34 ms。下一轮优先验证多块缺失时只补缺块，并轮换接收方扩样。Python 回归测试初次发现 drained 后仍可能记录落败路径，已改为按事件类型定位，12 项均通过。可离线打开 disk-comparison.html 逐图检查。实验容器已退出。

## 2026-12-19 主机 211 · Linux 原生编译部署

rms 用户目录 ipfs-relay-lab/release.bsL7yD4B。Linux amd64、4 核、约 8 GiB RAM、Python 3.12.3、OpenSSL 3.0.13，未核实公网出口地域。sudo Docker 可用，但两个镜像下载等待超过 4 分钟，已取消此次发起的拉取。使用 Go 模块代理下载官方 Go 1.26.12，按 sum.golang.org 校验工具链内容哈希后在项目目录安装。主机本地从源码编译 disknode、sidecar、platform，go vet 与写入进程单测通过。运行使用普通用户、独立 LevelDB、随机回环端口和权限 0600 的 Unix socket。无生产接入。安装和运行脚本见 deploy/，校验清单位于主机发布目录 SHA256SUMS。

首次探针因 OpenSSL 3 默认 PKCS#8 与原解码器不兼容而退出。原生模式已改用 OpenSSL 传统格式，临时身份仅在内存中。复测 DHT 9 个节点，Pinata 获取历史块 115095 字节。首轮发现 split_loop 导入时切换工作目录，导致两个数据库留在独立发布目录根部。已将切换动作移入其主入口，后续轮次各自使用独立 runs 子目录。

### 15:56:04 UTC 起，80 秒实时窗口

仅 PumpDev 订阅，25 个候选 token，2 个不支持的图片地址、2 个重复根。21 张 Pump.fun 图片进入配对，9 张在获知 CID 后 50 ms 请求，12 张在 1 秒后请求。实际启动偏差 P95 为 4 ms。B 获得的首份 CAR 来自 Pinata 17、普通 DHT 4，累计 2,841,082 字节，1 份多块。21/21 写入成功，离线完整复读摘要全部与旁路一致。写入 RPC P50/P95 为 12.80/33.46 ms，交接全程 18.71/50.38 ms。原始结果见 host211-check/events.jsonl 和 host211-check/comparison.html，主机对应 runs/20261219T155556Z.4fl5YQru。

| 组别 | HTTP GET 成功 P50/P95 ms | GET 后 0.5/1/3/10 秒完成数 | 事件后 0.5/1/3/10 秒完成数 | GET 超时 |
|---|---:|---|---|---:|
| A 普通 | 3162/5111 | 1/1/4/8 | 0/0/2/8 | 13/21 |
| B 旁路 | 330/1157 | 12/17/21/21 | 0/2/20/21 | 0/21 |

两端共同成功 8 对，摘要相同，B 均更快，配对节省中位数 2786 ms。13 对只有 B 在 10 秒内完成。A 和 B 的分位数分母分别为 8 和 21。角色固定、两端邻居不同，样本较小，不能归因为地域差异，不能直接外推至长期成功率。1 小时用户任务 relaylab-211-sample 已于 15:57:38 UTC 发起，计划以第二个新目录扩样，未启用开机自启或用户 linger。

首轮的 13 次 A 超时全部对应 Pinata 赢得 B 的取图竞速，供后续换节点与定向 Peering 对照。此统计不能直接推断内容由 Pinata 独家持有。

运行更正：15:57:38 UTC 的用户任务在 SSH 会话退出后停止，目录 20261219T155738Z.xBOP3Gb1 只含两条节点启动记录，不统计。15:58:15 UTC 改由临时 systemd 服务 relaylab-211-hour 以 rms 账号运行，目录 runs/20261219T155815Z.e7f3V0gg，采集目标 3600 秒，运行上限 3900 秒，MemoryMax 2600M，CPUQuota 250%。未开启 linger 或开机启动。两台节点在这个新目录分别创建 LevelDB，B 的 socket 权限 0600。这轮需独立复算，未纳入上表。
