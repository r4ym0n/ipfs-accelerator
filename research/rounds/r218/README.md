# Provider 定向实验

仅在隔离目录使用，样本、节点仓库及日志不提交。脚本读取用户的公开内容样本，访问实际 IPFS 来源，运行前核实目的地址与样本的公开范围。避免把私有 CID 发给外部服务。只用实验节点。

1. 根目录准备 peers（按 R218 排序，每行出现次数与 Peer ID）和 ids（每行一个 CID，50 条）。执行 python3 lookup.py >lookup.log 和 python3 httptrial.py >http.log。前者只查地址，后者从 Pinata V3 读原始根并校验。
2. 创建 v2 子目录，在其中提供相同的 peers、ids 和 Linux acceleratord。确认 trial.py 中所选的固定地址与对应 Peer ID 一致。在 v2 执行 python3 trial.py。使用临时 socket，不连接 Kubo。写回失败符合设计，只按日志 verified 计数。旧日志存在时拒绝覆盖。
3. 在实验根目录运行 python3 stats.py。输出每组总数、已验证、1 秒与 5 秒内完成、成功中位耗时、少数组编号、根胜者与连接事件数。顺序回放不等于新币冷读。
4. http224_test.go.txt 是可选 Go overlay 测试源，需要 VM 的 R208 数据。见 docs/rounds/R224.md。R226 动态发现属于 P1，本次不自动信任新地址。
