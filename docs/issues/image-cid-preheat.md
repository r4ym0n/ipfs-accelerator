# 已知 Image CID 时仍可能等待 Metadata 或被代币去重拦截

状态：待提交 GitHub Issue

## 影响
v0.4 预热器可能在已知图片 CID 时仍等待 Metadata，或因同一代币已入队而跳过稍后到达的图片提示。基于 b51aacc 代码审查，尚未用线上事件复现。建议作为后续性能优化。

## 复现步骤
1. 构造同时带有效 metadata_ref 和 image_ref 的候选，让 Metadata 请求延迟或失败。检查 fetchd/src/fetchd.py 的 Processor.process 是否立即启动原图预热。
2. 给同一 BSC 地址先提交 Metadata 候选，再由另一来源提交图片 CID。检查 deploy/field/bsc.py 的 Feed.admit 和 deploy/field/service.py 的 FieldStore.admit。当前先做代币去重，接受候选后才提交提前取块任务。
3. 记录图片提示到达、图片开始取块、Metadata 完成、图片可读四个时刻。区分来源没有提供图片字段和已经提供但被调度跳过两种情况。

## 验收建议
- 在既有资源限制和来源校验下，独立按完整图片引用合并预热请求，保留 UnixFS 路径。重复提示不重复下载。
- Metadata 阻塞、失败或代币已入队时，有效图片提示仍能触发预热。
- 保留代币与图片归属校验。提示和最终引用不一致时不得错误绑定。
- 覆盖双字段、不同到达顺序、重复提示、引用冲突及队列满的测试。
