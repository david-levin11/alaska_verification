#!/usr/bin/env bash
# Backfill hourly URMA fields and derive extrema one month at a time.
set -Eeuo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"
START=""
END="$(date -u +%F)"
REGION="alaska"
STORAGE_ARGS=()
while (( $# )); do
  case "$1" in
    --start|--end|--region)
      [[ $# -ge 2 ]] || { echo "$1 requires a value" >&2; exit 2; }
      case "$1" in
        --start) START="$2" ;;
        --end) END="$2" ;;
        --region) REGION="$2" ;;
      esac
      shift 2 ;;
    --local) STORAGE_ARGS=(--local); shift ;;
    *) echo "Usage: bash run_urma_backfill.sh --start YYYY-MM-DD [--end YYYY-MM-DD] [--region alaska|hawaii] [--local]" >&2; exit 2 ;;
  esac
done
[[ "$START" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ && "$END" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]] || {
  echo "Supply --start and optional --end as YYYY-MM-DD (UTC)" >&2; exit 2;
}
[[ "$(date -u -d "$START" +%F)" == "$START" && "$(date -u -d "$END" +%F)" == "$END" ]] || exit 2
[[ "$START" < "$END" ]] || { echo "--start must precede --end" >&2; exit 2; }
case "$REGION" in
  alaska|ak) REGION=alaska; REGION_PREFIX="" ;;
  hawaii|hi) REGION=hawaii; REGION_PREFIX="hawaii/" ;;
  *) echo "Unsupported region: $REGION" >&2; exit 2 ;;
esac
LOG_DIR="${LOG_DIR:-./${REGION_PREFIX}logs}"
mkdir -p "$LOG_DIR"
exec 9>"$LOG_DIR/daily_archives.lock"
flock -n 9 || { echo "A daily archive/backfill job is already running; retry after it finishes" >&2; exit 1; }
run_command() {
  if [[ "${DRY_RUN:-0}" == 1 ]]; then
    printf 'DRY_RUN:'
    printf ' %q' "$@"
    printf '\n'
  else
    "$@"
  fi
}
CURRENT="$START"
while [[ "$CURRENT" < "$END" ]]; do
  NEXT="$(date -u -d "${CURRENT:0:7}-01 +1 month" +%F)"
  [[ "$NEXT" > "$END" ]] && NEXT="$END"
  WARMUP="$(date -u -d "$CURRENT 00:00 UTC -18 hours" '+%Y-%m-%d %H:%M')"
  for ELEMENT in Wind Gust temp2m dewpoint2m rh; do
    run_command python run_model_archiver.py --model urma --element "$ELEMENT" \
      --start "$WARMUP" --end "$NEXT" --region "$REGION" "${STORAGE_ARGS[@]}"
  done
  run_command python run_urma_extrema.py --start "$CURRENT" --end "$NEXT" \
    --region "$REGION" "${STORAGE_ARGS[@]}"
  CURRENT="$NEXT"
done
