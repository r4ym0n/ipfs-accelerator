#!/usr/bin/env bash
# BSC 输入源竞速一键入口。只订阅公开 WebSocket，不下载图片，不触碰生产服务。
# 使用方式：编辑下面参数后执行 bash deploy/production/feed-ab.sh；离线包内执行 bash feed-ab.sh。
set -euo pipefail

# auto 表示不覆盖 .env；.env 也未设置时使用 compose.yaml 默认。
# 要测自己的源，把 auto 改成如 abc=wss://你的BSC websocket,publicnode=wss://bsc-rpc.publicnode.com。
# 多个源用英文逗号分隔，格式必须是 name=wss://...。
FEED_AB_RPC_ENDPOINTS="${FEED_AB_RPC_ENDPOINTS:-auto}"

# 总窗口、连接预热窗口和平局窗口；auto 同样表示沿用 .env 或 compose 默认。
FEED_AB_SECONDS="${FEED_AB_SECONDS:-auto}"
FEED_AB_WARMUP_SECONDS="${FEED_AB_WARMUP_SECONDS:-auto}"
FEED_AB_TIE_MS="${FEED_AB_TIE_MS:-auto}"

# Shrine adapter 默认由 compose 开启；把 auto 改成 0 可关闭。通常不需要改 Shrine endpoint。
FEED_AB_ENABLE_SHRINE="${FEED_AB_ENABLE_SHRINE:-auto}"
FEED_AB_SHRINE_ENDPOINT="${FEED_AB_SHRINE_ENDPOINT:-auto}"

# 结果根目录。每次运行自动创建时间戳子目录；也可用 FEED_AB_CASE_DIR 指定完整目录。
FEED_AB_OUT_ROOT="${FEED_AB_OUT_ROOT:-runs/feed-ab}"

for config_name in FEED_AB_RPC_ENDPOINTS FEED_AB_SECONDS FEED_AB_WARMUP_SECONDS FEED_AB_TIE_MS FEED_AB_ENABLE_SHRINE FEED_AB_SHRINE_ENDPOINT; do
  if [[ "${!config_name}" == "auto" ]]; then
    unset "$config_name"
  else
    export "$config_name"
  fi
done

script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" >/dev/null 2>&1 && pwd)"
if [[ -f "$script_dir/compose.yaml" ]]; then
  root="$script_dir"
else
  root="$(cd -- "$script_dir/../.." >/dev/null 2>&1 && pwd)"
fi
cd "$root"

existing_feed_ab="$(docker ps --filter label=com.docker.compose.service=feed-ab --format '{{.Names}}' 2>/dev/null || true)"
if [[ -n "$existing_feed_ab" ]]; then
  echo "警告：仍有运行中的 feed-ab 容器；部分供应商会拒绝第二个并发连接：" >&2
  echo "$existing_feed_ab" >&2
  existing_names="$(printf '%s\n' "$existing_feed_ab" | tr '\n' ' ')"
  echo "如不是有意并行测量，请先执行：docker rm -f $existing_names" >&2
fi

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

run_name="feed-ab-$(date -u +%Y%m%d%H%M%S)-$$"
cleanup_container() {
  docker rm -f "$run_name" >/dev/null 2>&1 || true
}
stop_with_cleanup() {
  cleanup_container
  exit "$1"
}
trap cleanup_container EXIT
trap 'stop_with_cleanup 129' HUP
trap 'stop_with_cleanup 130' INT
trap 'stop_with_cleanup 143' TERM

echo "结果目录: $host_case_dir"
docker compose --profile feed-ab run --rm --name "$run_name" --no-deps \
  --user "$(id -u):$(id -g)" \
  -v "$host_case_dir:/out" \
  -e FEED_AB_OUTDIR=/out \
  feed-ab 2>&1 | tee "$host_case_dir/stdout.jsonl" &
measurement_pid=$!
if wait "$measurement_pid"; then
  measurement_rc=0
else
  measurement_rc=$?
fi
if [[ "$measurement_rc" -ne 0 ]]; then
  exit "$measurement_rc"
fi

echo
echo "报告: $host_case_dir/REPORT.md"
echo "摘要: $host_case_dir/summary.final.json"
echo "控制台日志: $host_case_dir/stdout.jsonl"
