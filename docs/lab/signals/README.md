# 从本机能观察到什么

## 未知 CID

* [Boxo v0.34.0 入站 tracer](https://github.com/ipfs/boxo/blob/v0.34.0/bitswap/client/client.go#L526-L544) 能看见邻居发送给自己的消息。[新连接可重发未完成的请求](https://github.com/ipfs/boxo/blob/v0.34.0/bitswap/client/internal/peermanager/peerwantmanager.go#L118-L135)。WANT_HAVE 表示邻居在问谁有这个块，不能把请求方当作提供者。观察器只记非取消请求的首次 multihash 摘要、时间、类型，最多处理 5 万项，不向外发起内容请求。没有全网视图。
* [Kademlia v0.34.0 发布和查找](https://github.com/libp2p/go-libp2p-kad-dht/blob/v0.34.0/routing.go#L394-L465) 以 multihash 为键，发布向附近节点发送记录。[接收端](https://github.com/libp2p/go-libp2p-kad-dht/blob/v0.34.0/handlers.go#L340-L374) 校验发布者和地址。[客户端模式](https://github.com/libp2p/go-libp2p-kad-dht/blob/v0.34.0/dht.go#L805-L822) 不接收这类发布。记录可重复发布，首次查到的时刻不能还原上传时刻。
* [index-provider v0.17.0](https://github.com/ipni/index-provider/blob/v0.17.0/engine/engine.go) 在本地发布并设置根后可以发送公告。HTTP 和 GossipSub 配置各自独立，不能由参考实现推断 Pinata 开了哪条通道。[go-libipni v0.6.19](https://github.com/ipni/go-libipni/blob/v0.6.19/announce/receiver.go) 消费的是广告指针。使用 [storetheindex v0.14.1 引导列表](https://github.com/ipni/storetheindex/blob/v0.14.1/config/bootstrap.go) 和 /indexer/ingest/mainnet，日志 mesh 是 ListPeers 数。
* 已知发布者可以直接读签名 head，校验固定身份、每份广告签名与 Provider、广告和条目块 CID。沿 PreviousID 和 EntryChunk.Next 遍历。首次只读链头，以后每轮最多 4 份广告，每份 4 页。gap 表示碰到预算上限仍有未知前序，more 表示还有分页。当前仅支持该源 DAG-JSON 和 EntryChunk，未实现 HAMT、全量补洞或删除状态索引。签名证明发布来源，条目只有 multihash，缺少 codec、代币关系和文件可用性证明。

## 已知 CID

[Boxo 会话](https://github.com/ipfs/boxo/blob/v0.34.0/bitswap/client/internal/session/session.go#L327-L410) 可先向已连接邻居发送 WANT_HAVE。空闲或全部否定响应可触发 Provider 搜索。[默认延迟](https://github.com/ipfs/boxo/blob/v0.34.0/bitswap/client/internal/defaults/defaults.go) 约 1 秒，属于搜索触发条件。[查询管理器](https://github.com/ipfs/boxo/blob/v0.34.0/routing/providerquerymanager/providerquerymanager.go#L359-L385) 收到记录后还需连接。search.go 记录 FindProvidersAsync 调用、首条记录、首个带地址的记录与根块哈希通过时刻，-1 表示返回前未观察到。无法由这些时间归因实际供块者。

优先实验是将已验证发布者的近期 multihash 映射到供块路径。交易给出完整 CID 后命中映射则优先向该连接请求，同时保留普通取块对照。对比实际首个有效块、完整文件和离线网关复读。已有映射但已常驻连接时，必须证明还能省时间。另一个可检验机会是复用 [NewSession](https://github.com/ipfs/boxo/blob/v0.34.0/bitswap/client/client.go) 保留同一 UnixFS 文件子块的供块者信息，分别统计单块和多块。

## 复跑

从项目根运行，使用已有 Go 环境与 Docker linux/arm64。先确保独立 gateway_loop 正在产生新交易。三路采集应在重叠时间窗运行，使用新的输出名保存另一轮数据。signal_metrics.py 默认读取首次实验文件，listen-repeat 为可选项。原始 JSONL 仅在本机保留。

```sh
(cd signals && CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -o ../.lab-kubo/diag .)
python3 observe.py 180s > listen-new.jsonl &
python3 signed_feed.py 105 > signed-new.jsonl &
python3 search_compare.py 107 search-new
wait
python3 signal_metrics.py listen-new signed-new search-new
```
