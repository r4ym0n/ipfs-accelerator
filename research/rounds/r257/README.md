# R257 Helius LaserStream gRPC vs PumpDev

只读测量脚本，不复用生产服务，不写 Kubo。它同时连接：

- Helius LaserStream / Yellowstone gRPC transaction stream（`processed`）
- PumpDev websocket `subscribeNewToken`

两端都以本机接收时刻为 first-seen clock，按精确 transaction signature 配对。gRPC 侧使用 pump program + 固定 mint-authority PDA `TSLvdd1pWpHVjahSpsvCXUbgwsL3JAcvokwaKt1eokM` 过滤，并解码当前主流 `create_v2` 及旧 `create` 指令。

不要把 Helius key 写入命令行或文件；使用环境变量：

```bash
export GEYSER_X_TOKEN_HELIUS_TYO=...
uv run --python 3.12 --with grpcio --with grpcio-tools --with websockets \
  python research/rounds/r257/helius_pump_race.py \
  --seconds 300 --warmup 2 \
  --out runs/r257/<run>/events.ndjson \
  --summary runs/r257/<run>/summary.json
```

`proto/` 是 Yellowstone 官方 proto 快照，生成的 Python protobuf 代码只写入对应 run 目录，不提交。
