#!/usr/bin/env bash
# BSC 输入源竞速一键入口。只订阅公开 WebSocket，不下载图片，不触碰生产服务。
# 使用方式：编辑下面参数后执行 bash deploy/production/feed-ab.sh；离线包内执行 bash feed-ab.sh。
set -euo pipefail

# 在开头追加自己的源：abc=wss://你的BSC websocket,
# 多个源用英文逗号分隔，格式必须是 name=wss://...。
FEED_AB_RPC_ENDPOINTS="${FEED_AB_RPC_ENDPOINTS:-publicnode=wss://bsc-rpc.publicnode.com}"

# 总窗口、连接预热窗口和平局窗口。
FEED_AB_SECONDS="${FEED_AB_SECONDS:-1800}"
FEED_AB_WARMUP_SECONDS="${FEED_AB_WARMUP_SECONDS:-20}"
FEED_AB_TIE_MS="${FEED_AB_TIE_MS:-20}"

# Shrine adapter 默认开启；改成 0 可关闭。通常不需要改 Shrine endpoint。
FEED_AB_ENABLE_SHRINE="${FEED_AB_ENABLE_SHRINE:-1}"
FEED_AB_SHRINE_ENDPOINT="${FEED_AB_SHRINE_ENDPOINT:-shrine=wss://api.shrine.trade/bnb/api/launches/ws?protocols=FLAP}"

# 结果根目录。每次运行自动创建时间戳子目录；也可用 FEED_AB_CASE_DIR 指定完整目录。
FEED_AB_OUT_ROOT="${FEED_AB_OUT_ROOT:-runs/feed-ab}"

export FEED_AB_RPC_ENDPOINTS FEED_AB_SECONDS FEED_AB_WARMUP_SECONDS FEED_AB_TIE_MS
export FEED_AB_ENABLE_SHRINE FEED_AB_SHRINE_ENDPOINT

script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" >/dev/null 2>&1 && pwd)"
if [[ -f "$script_dir/compose.yaml" ]]; then
  root="$script_dir"
else
  root="$(cd -- "$script_dir/../.." >/dev/null 2>&1 && pwd)"
fi
cd "$root"

image="$(docker compose --profile feed-ab config --images 2>/dev/null | sed -n '1p')"
if [[ -z "$image" ]]; then
  echo "无法解析 feed-ab 镜像名；请在仓库根目录或离线包目录运行" >&2
  exit 2
fi
if ! docker run --rm --entrypoint python "$image" -c 'import feed_ab' >/dev/null 2>&1; then
  echo "镜像 $image 不含 feed_ab，先构建 accelerator 镜像..."
  docker compose build accelerator
fi

case_dir="${FEED_AB_CASE_DIR:-$FEED_AB_OUT_ROOT/$(date -u +%Y%m%d-%H%M%SZ)}"
if [[ "$case_dir" = /* ]]; then
  host_case_dir="$case_dir"
else
  host_case_dir="$PWD/$case_dir"
fi
mkdir -p "$host_case_dir"
for result_file in stdout.jsonl events.jsonl summary.partial.json summary.final.json REPORT.md; do
  if [[ -e "$host_case_dir/$result_file" ]]; then
    echo "结果目录已包含 $result_file；请换一个空目录，避免覆盖历史结果" >&2
    exit 2
  fi
done

echo "结果目录: $host_case_dir"
docker compose --profile feed-ab run --rm --no-deps \
  --user "$(id -u):$(id -g)" \
  -v "$host_case_dir:/out" \
  -e FEED_AB_OUTDIR=/out \
  feed-ab 2>&1 | tee "$host_case_dir/stdout.jsonl"

echo
echo "报告: $host_case_dir/REPORT.md"
echo "摘要: $host_case_dir/summary.final.json"
echo "控制台日志: $host_case_dir/stdout.jsonl"
