#!/usr/bin/env bash
# Wrapper to call the archiver per model/element on a daily UTC window.
# Special hours:
#   - nbm core: 01Z through 19Z inclusive
#   - nbm deterministic QMD and nbmqmd: 00Z through 18Z inclusive
#   - others:       START=YYYYmmdd0000, END=(YYYYmmdd+1)0000
#
# Usage:
#   ./run_daily_archives.sh                 # uses yesterday UTC
#   ./run_daily_archives.sh 2025-11-02      # run for a specific UTC date
#   ./run_daily_archives.sh --start 202511010100 --end 202511020000  # override
#
# Hawaii: ./run_daily_archives.sh --region hawaii [YYYY-MM-DD]
# Env:
#   REGION=alaska        # or hawaii; --region overrides this
#   DRY_RUN=1
#   LOG_DIR=/path
#   MODELS="nbm hrrr"
#   RUN_NDFD=1           # 0 to skip the NDFD loop
#   NDFD_ELEMENTS="..."  # optional override for NDFD elements
#   RUN_OBS=1            # 0 to skip the OBS loop
#   OBS_ELEMENTS="..."   # optional override for OBS elements
#   RUN_NDFD_EXP=1 NDFD_EXP_INPUT_DIR=/local/exports  # opt-in experimental workflow
#   NDFD_EXP_ARCHIVE_ROOT=/local/model              # default: regional model/
#   RUN_OBS_EXP=1 RUN_OBS_12HR=1                    # both follow RUN_OBS (default 1)
#   OBS_EXP_LOOKBACK_DAYS=7                         # retry completed recent windows
#   RUN_URMA_EXTREMA=1                             # derive completed temperature windows
#   RUN_APRFC=1 RUN_APRFC_STATUS=1                 # Alaska only; follows RUN_OBS by default
#   APRFC_ARCHIVE_ROOT=/path/model/aprfc            # optional dedicated local/S3 root
#   APRFC_PRECIP_UNITS=in                          # confirmed APRFC source units: inches

set -Eeuo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"

# Accept --region anywhere; REGION is also supported for cron wrappers.
REGION="${REGION:-alaska}"
POSITIONAL_ARGS=()
while (( $# )); do
  if [[ "$1" == "--region" ]]; then
    [[ $# -ge 2 ]] || { echo "--region requires alaska or hawaii" >&2; exit 2; }
    REGION="$2"; shift 2
  else
    POSITIONAL_ARGS+=("$1"); shift
  fi
done
set -- "${POSITIONAL_ARGS[@]}"
case "$REGION" in
  alaska|ak) REGION=alaska; REGION_PREFIX="" ;;
  hawaii|hi) REGION=hawaii; REGION_PREFIX="hawaii/" ;;
  *) echo "Unsupported region: $REGION" >&2; exit 2 ;;
esac
REGION_ARGS=(--region "$REGION")

# REFS defaults: retry two UTC days plus the earliest six-hour-lagged source run.
RUN_REFS="${RUN_REFS:-1}"
REFS_LOOKBACK_DAYS="${REFS_LOOKBACK_DAYS:-2}"
SOURCE_STORAGE="${SOURCE_STORAGE:-local}"
REFS_OUTPUT_ROOT="${REFS_OUTPUT_ROOT:-${REGION_PREFIX}derived/refs}"
if [[ ! "$REFS_LOOKBACK_DAYS" =~ ^[1-9][0-9]*$ ]]; then
  echo "REFS_LOOKBACK_DAYS must be a positive integer" >&2; exit 2
fi
STORAGE_ARGS=()
case "$SOURCE_STORAGE" in
  local) STORAGE_ARGS=(--local); REFS_ARCHIVE_ROOT="${REFS_ARCHIVE_ROOT:-${REGION_PREFIX}model}" ;;
  s3) REFS_ARCHIVE_ROOT="${REFS_ARCHIVE_ROOT:-s3://alaska-verification/${REGION_PREFIX}}" ;;
  *) echo "SOURCE_STORAGE must be local or s3" >&2; exit 2 ;;
esac

# Experimental data are local files, independently of SOURCE_STORAGE.
# Forecast imports are opt-in; observation profiles follow the daily OBS job.
RUN_NDFD_EXP="${RUN_NDFD_EXP:-0}"
RUN_OBS_EXP="${RUN_OBS_EXP:-${RUN_OBS:-1}}"
RUN_OBS_12HR="${RUN_OBS_12HR:-${RUN_OBS:-1}}"
RUN_APRFC="${RUN_APRFC:-${RUN_OBS:-1}}"
RUN_APRFC_STATUS="${RUN_APRFC_STATUS:-${RUN_APRFC}}"
NDFD_EXP_ARCHIVE_ROOT="${NDFD_EXP_ARCHIVE_ROOT:-${REGION_PREFIX}model}"
NDFD_EXP_REPLACE_CONFLICTS="${NDFD_EXP_REPLACE_CONFLICTS:-0}"
NDFD_EXP_RECURSIVE="${NDFD_EXP_RECURSIVE:-0}"
OBS_EXP_REPLACE_CONFLICTS="${OBS_EXP_REPLACE_CONFLICTS:-1}"
OBS_EXP_LOOKBACK_DAYS="${OBS_EXP_LOOKBACK_DAYS:-7}"
for flag in RUN_NDFD_EXP RUN_OBS_EXP RUN_OBS_12HR RUN_APRFC RUN_APRFC_STATUS NDFD_EXP_REPLACE_CONFLICTS NDFD_EXP_RECURSIVE OBS_EXP_REPLACE_CONFLICTS; do
  [[ "${!flag}" =~ ^[01]$ ]] || { echo "$flag must be 0 or 1" >&2; exit 2; }
done
if [[ "$RUN_NDFD_EXP" == 1 ]]; then
  [[ -n "${NDFD_EXP_INPUT_DIR:-}" && -d "$NDFD_EXP_INPUT_DIR" ]] || {
    echo "RUN_NDFD_EXP=1 requires an existing NDFD_EXP_INPUT_DIR directory" >&2; exit 2;
  }
fi
if [[ "$RUN_OBS_EXP" == 1 || "$RUN_OBS_12HR" == 1 ]]; then
  [[ "$OBS_EXP_LOOKBACK_DAYS" =~ ^[1-9][0-9]*$ ]] || {
    echo "OBS_EXP_LOOKBACK_DAYS must be a positive integer" >&2; exit 2;
  }
fi
if [[ "$RUN_NDFD_EXP" == 1 || "$RUN_OBS_EXP" == 1 || "$RUN_OBS_12HR" == 1 ]]; then
  [[ "$NDFD_EXP_ARCHIVE_ROOT" != *://* ]] || {
    echo "NDFD_EXP_ARCHIVE_ROOT must be a local model directory" >&2; exit 2;
  }
fi

declare -A AVAILABLE_FIELDS=(
  [nbm]="Wind snow6hr snow24hr snow48hr snow72hr precip6hr precip24hr maxt mint minrh"
  [nbmqmd]="precip24hr precip6hr maxt mint Wind Gust rh"
  [hrrr]="Wind rh precip6hr snow6hr temp2m"
  [rrfs]="Wind rh precip6hr snow6hr temp2m"
  [rrfsens]="Wind rh precip6hr snow6hr temp2m"
  [urma]="Wind Gust temp2m dewpoint2m rh"
)

# NDFD elements (keys of your NDFD_DICT)
DEFAULT_NDFD_ELEMENTS=("Wind" "Gust" "rh" "minrh" "precip6hr" "maxt" "mint" "snow6hr")

# OBS elements
DEFAULT_OBS_ELEMENTS=("Wind" "rh" "minrh" "precip24hr" "precip6hr" "maxt" "mint" "temp2m")

# Hawaii shares the supported non-snow fields; no HRRR domain exists.
DEFAULT_REFS_ELEMENTS="Wind rh precip6hr snow6hr temp2m"
if [[ "$REGION" == "hawaii" ]]; then
  unset 'AVAILABLE_FIELDS[hrrr]'
  for model in "${!AVAILABLE_FIELDS[@]}"; do
    filtered=()
    for element in ${AVAILABLE_FIELDS[$model]}; do
      [[ "$element" == snow* ]] || filtered+=("$element")
    done
    AVAILABLE_FIELDS[$model]="${filtered[*]}"
  done
  DEFAULT_NDFD_ELEMENTS=("Wind" "Gust" "rh" "minrh" "precip6hr" "maxt" "mint")
  DEFAULT_REFS_ELEMENTS="Wind rh precip6hr temp2m"
  for element in ${REFS_ELEMENTS:-$DEFAULT_REFS_ELEMENTS} ${NDFD_ELEMENTS:-${DEFAULT_NDFD_ELEMENTS[*]}} ${OBS_ELEMENTS:-${DEFAULT_OBS_ELEMENTS[*]}}; do
    [[ "$element" != snow* ]] || { echo "Snow archiving is disabled for Hawaii" >&2; exit 2; }
  done
fi

ts() { date -u +"%Y-%m-%d %H:%M:%S UTC"; }
log_info()  { echo "[$(ts)] [INFO ] $*"; }
log_warn()  { echo "[$(ts)] [WARN ] $*" >&2; }
log_error() { echo "[$(ts)] [ERROR] $*" >&2; }

START_ARG=""
END_ARG=""
DATE_ARG="${1-}"

if [[ "${1-}" == "--start" ]]; then
  START_ARG="${2-}"; shift 2 || true
  if [[ "${1-}" == "--end" ]]; then
    END_ARG="${2-}"; shift 2 || true
  else
    log_error "When using --start you must also supply --end."
    exit 2
  fi
elif [[ -n "${DATE_ARG}" && "${DATE_ARG}" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]]; then
  :
else
  DATE_ARG=""
fi

# Determine base UTC date (the "day" we’re running)
if [[ -n "${START_ARG}" && -n "${END_ARG}" ]]; then
  GLOBAL_START="${START_ARG}"
  GLOBAL_END="${END_ARG}"
else
  if [[ -n "${DATE_ARG}" ]]; then
    BASE_DATE="${DATE_ARG}"
  else
    BASE_DATE="$(date -u -d "yesterday" +%F)"
  fi
fi

LOG_DIR="${LOG_DIR:-./${REGION_PREFIX}logs}"
mkdir -p "$LOG_DIR"
# A monthly Parquet is a read/modify/write object: prevent overlapping cron jobs.
exec 9>"$LOG_DIR/daily_archives.lock"
if ! flock -n 9; then
  echo "Another daily archive job is running" >&2; exit 1
fi
RUN_STAMP="$(date -u +%Y%m%d_%H%M%S)"
LOG_FILE="${LOG_DIR}/archive_${RUN_STAMP}.log"

log_info "Region: ${REGION}. Mode: UTC. Base date: ${BASE_DATE:-explicit}  (log: $LOG_FILE)" | tee -a "$LOG_FILE"

# Allow narrowing the model set
if [[ -n "${MODELS:-}" ]]; then
  read -r -a MODEL_LIST <<< "${MODELS}"
else
  MODEL_LIST=("${!AVAILABLE_FIELDS[@]}")
fi

# Fail unsupported overrides before any downloads are started.
for model in "${MODEL_LIST[@]}"; do
  if [[ -z "${AVAILABLE_FIELDS[$model]+set}" ]]; then
    log_error "Model '$model' is not supported by the daily wrapper for $REGION"; exit 2
  fi
done
RC=0
declare -A REFS_FAILED_SOURCES=()
URMA_TEMP_FAILED=0

# -------------------------------
# Main model→element loop (NBM/HRRR/RRFS/URMA/NBMQMD*)
# -------------------------------
for model in "${MODEL_LIST[@]}"; do
  if [[ -z "${AVAILABLE_FIELDS[$model]+set}" ]]; then
    log_warn "Model '${model}' not in AVAILABLE_FIELDS; skipping." 2>&1 | tee -a "$LOG_FILE"
    continue
  fi

  IFS=' ' read -r -a elements <<< "${AVAILABLE_FIELDS[$model]}"

  for element in "${elements[@]}"; do
    # Compute START/END per model
    if [[ -n "${GLOBAL_START:-}" && -n "${GLOBAL_END:-}" ]]; then
      START="${GLOBAL_START}"
      END="${GLOBAL_END}"
    else
      # run_model_archiver includes both endpoints. Avoid requesting tomorrow.
      if [[ "$model" == "nbm" && ! "$element" =~ ^(precip6hr|precip24hr|maxt|mint|minrh)$ ]]; then
        START="$(date -u -d "${BASE_DATE} 01:00" +%Y%m%d%H)00"
        END="$(date -u -d "${BASE_DATE} 19:00" +%Y%m%d%H)00"
      elif [[ "$model" == "nbm" || "$model" == "nbmqmd" ]]; then
        START="$(date -u -d "${BASE_DATE} 00:00" +%Y%m%d%H)00"
        END="$(date -u -d "${BASE_DATE} 18:00" +%Y%m%d%H)00"
      elif [[ "$model" =~ ^(hrrr|rrfs|rrfsens)$ ]]; then
        START="$(date -u -d "${BASE_DATE} 00:00" +%Y%m%d%H)00"
        END="$(date -u -d "${BASE_DATE} 18:00" +%Y%m%d%H)00"
      elif [[ "$model" == "nbm_exp" ]]; then
        START="$(date -u -d "${BASE_DATE} 01:00" +%Y%m%d%H)00"
        END="$(date -u -d "${BASE_DATE} +1 day 01:00" +%Y%m%d%H)00"
      else
        START="$(date -u -d "${BASE_DATE} 00:00" +%Y%m%d%H)00"
        END="$(date -u -d "${BASE_DATE} +1 day 00:00" +%Y%m%d%H)00"
      fi
    fi

    if [[ "$RUN_REFS" == "1" && -z "${GLOBAL_START:-}" && "$model" =~ ^(hrrr|rrfs|rrfsens)$ ]]; then
      base_epoch=$(date -u -d "${BASE_DATE} 00:00" +%s)
      source_epoch=$((base_epoch - (REFS_LOOKBACK_DAYS - 1) * 86400 - 21600))
      START=$(date -u -d "@${source_epoch}" +%Y%m%d%H%M)
      END=$(date -u -d "@$((base_epoch + 64800))" +%Y%m%d%H%M)
    fi

    cmd=( python run_model_archiver.py "${REGION_ARGS[@]}"
          --start "${START}"
          --end "${END}"
          --model "${model}"
          --element "${element}"
          "${STORAGE_ARGS[@]}" )

    if [[ "${DRY_RUN:-0}" == "1" ]]; then
      log_info "DRY_RUN: ${cmd[*]}" | tee -a "$LOG_FILE"
      continue
    fi

    log_info "Running: ${cmd[*]}" | tee -a "$LOG_FILE"
    if "${cmd[@]}" >>"$LOG_FILE" 2>&1; then
      log_info "OK: model=${model} element=${element} (START=${START} END=${END})" | tee -a "$LOG_FILE"
    else
      source_status=$?
      log_error "FAILED: model=${model} element=${element} (START=${START} END=${END})" 2>&1 | tee -a "$LOG_FILE"
      RC=1
      if [[ "$model" == urma && "$element" == temp2m ]]; then URMA_TEMP_FAILED=1; fi
      # Exit 3 means complete grids were saved. Still derive unaffected REFS cases.
      if [[ "$source_status" != 3 && "$model" =~ ^(hrrr|rrfs|rrfsens)$ ]]; then
        source_element="${element,,}"
        REFS_FAILED_SOURCES["$source_element"]="${REFS_FAILED_SOURCES[$source_element]:-} $model"
      fi
    fi
  done
done

# Derive completed temperature windows from stored hourly analyses. Retry recent
# endpoints, including windows spanning UTC days and calendar months.
if [[ " ${MODEL_LIST[*]} " == *" urma "* && "${RUN_URMA_EXTREMA:-1}" == 1 ]]; then
  if [[ "$URMA_TEMP_FAILED" == 1 ]]; then
    log_error "Skipping URMA extrema because temperature archiving failed" 2>&1 | tee -a "$LOG_FILE"
  else
    if [[ -n "${GLOBAL_START:-}" ]]; then
      URMA_EXTREMA_START="$GLOBAL_START"
      URMA_EXTREMA_END="$GLOBAL_END"
    else
      URMA_EXTREMA_START="$(date -u -d "${BASE_DATE} -1 day 00:00" +%Y%m%d%H%M)"
      URMA_EXTREMA_END="$(date -u -d "${BASE_DATE} +1 day 00:00" +%Y%m%d%H%M)"
    fi
    extrema_cmd=(python run_urma_extrema.py "${REGION_ARGS[@]}" --start "$URMA_EXTREMA_START"
                 --end "$URMA_EXTREMA_END" "${STORAGE_ARGS[@]}")
    if [[ "${DRY_RUN:-0}" == 1 ]]; then
      log_info "DRY_RUN: ${extrema_cmd[*]}" | tee -a "$LOG_FILE"
    elif "${extrema_cmd[@]}" >>"$LOG_FILE" 2>&1; then
      log_info "OK: URMA temperature extrema" | tee -a "$LOG_FILE"
    else
      log_error "FAILED: URMA temperature extrema" 2>&1 | tee -a "$LOG_FILE"
      RC=1
    fi
  fi
fi

# Process each element independently after all selected source jobs finish.
# A failed source or statistics job must not block unrelated derived fields.
if [[ "$RUN_REFS" == "1" ]]; then
  read -r -a refs_elements <<< "${REFS_ELEMENTS:-$DEFAULT_REFS_ELEMENTS}"
  for element in "${refs_elements[@]}"; do
    refs_element="${element,,}"
    if [[ -n "${REFS_FAILED_SOURCES[$refs_element]:-}" ]]; then
      log_error "Skipping REFS element=$refs_element because source archiver(s) failed:${REFS_FAILED_SOURCES[$refs_element]}" 2>&1 | tee -a "$LOG_FILE"
      continue
    fi
    refs_cmd=(python run_refs_processing.py "${REGION_ARGS[@]}" --recover
              --archive-root "$REFS_ARCHIVE_ROOT" --output-root "$REFS_OUTPUT_ROOT"
              --threshold-config "${REFS_THRESHOLD_CONFIG:-refs_thresholds.json}"
              --elements "$refs_element")
    if [[ -n "${GLOBAL_START:-}" ]]; then
      refs_cmd+=(--start "$GLOBAL_START" --end "$GLOBAL_END")
    else
      refs_cmd+=(--date "$BASE_DATE" --lookback-days "$REFS_LOOKBACK_DAYS")
    fi
    if [[ -n "${REFS_AWS_PROFILE:-}" ]]; then refs_cmd+=(--aws-profile "$REFS_AWS_PROFILE"); fi
    if [[ "${REFS_ALLOW_INCOMPLETE:-0}" == "1" ]]; then refs_cmd+=(--allow-incomplete); fi
    if [[ "${DRY_RUN:-0}" == "1" ]]; then
      log_info "DRY_RUN: ${refs_cmd[*]}" | tee -a "$LOG_FILE"
    else
      log_info "Running: ${refs_cmd[*]}" | tee -a "$LOG_FILE"
      if "${refs_cmd[@]}" >>"$LOG_FILE" 2>&1; then
        log_info "OK: REFS element=$refs_element monthly statistics" | tee -a "$LOG_FILE"
      else
        log_error "FAILED: REFS element=$refs_element monthly statistics" 2>&1 | tee -a "$LOG_FILE"
        RC=1
      fi
    fi
  done
fi

# -------------------------------
# NDFD loop (elements = keys of NDFD_DICT)
# -------------------------------
RUN_NDFD="${RUN_NDFD:-1}"
if [[ "$RUN_NDFD" == "1" ]]; then
  if [[ -n "${NDFD_ELEMENTS:-}" ]]; then
    read -r -a NDFD_ELEMS <<< "${NDFD_ELEMENTS}"
  else
    NDFD_ELEMS=("${DEFAULT_NDFD_ELEMENTS[@]}")
  fi

  for element in "${NDFD_ELEMS[@]}"; do
    if [[ -n "${GLOBAL_START:-}" && -n "${GLOBAL_END:-}" ]]; then
      NDFD_START="${GLOBAL_START}"
      NDFD_END="${GLOBAL_END}"
    else
      NDFD_START="$(date -u -d "${BASE_DATE} 00:00" +%Y%m%d%H)00"
      NDFD_END="$(date -u -d "${BASE_DATE} +1 day 00:00" +%Y%m%d%H)00"
    fi

    ndfd_cmd=( python run_ndfd_archiver.py "${REGION_ARGS[@]}"
               --start "${NDFD_START}"
               --end "${NDFD_END}"
               --element "${element}"
               "${STORAGE_ARGS[@]}" )

    if [[ "${DRY_RUN:-0}" == "1" ]]; then
      log_info "DRY_RUN: ${ndfd_cmd[*]}" | tee -a "$LOG_FILE"
      continue
    fi

    log_info "Running: ${ndfd_cmd[*]}" | tee -a "$LOG_FILE"
    if "${ndfd_cmd[@]}" >>"$LOG_FILE" 2>&1; then
      log_info "OK: NDFD element=${element} (START=${NDFD_START} END=${NDFD_END})" | tee -a "$LOG_FILE"
    else
      log_error "FAILED: NDFD element=${element} (START=${NDFD_START} END=${NDFD_END})" 2>&1 | tee -a "$LOG_FILE"
      RC=1
    fi
  done
else
  log_info "RUN_NDFD=0 → skipping NDFD loop." | tee -a "$LOG_FILE"
fi

# -------------------------------
# OBS loop
# -------------------------------
RUN_OBS="${RUN_OBS:-1}"
if [[ "$RUN_OBS" == "1" ]]; then
  if [[ -n "${OBS_ELEMENTS:-}" ]]; then
    read -r -a OBS_ELEMS <<< "${OBS_ELEMENTS}"
  else
    OBS_ELEMS=("${DEFAULT_OBS_ELEMENTS[@]}")
  fi

  for element in "${OBS_ELEMS[@]}"; do
    if [[ -n "${GLOBAL_START:-}" && -n "${GLOBAL_END:-}" ]]; then
      OBS_START="${GLOBAL_START}"
      OBS_END="${GLOBAL_END}"
    else
      OBS_START="$(date -u -d "${BASE_DATE} 00:00" +%Y%m%d%H)00"
      OBS_END="$(date -u -d "${BASE_DATE} +1 day 00:00" +%Y%m%d%H)00"
    fi

    obs_cmd=( python run_obs_archiver.py "${REGION_ARGS[@]}"
              --start "${OBS_START}"
              --end "${OBS_END}"
              --element "${element}"
              "${STORAGE_ARGS[@]}" )

    if [[ "${DRY_RUN:-0}" == "1" ]]; then
      log_info "DRY_RUN: ${obs_cmd[*]}" | tee -a "$LOG_FILE"
      continue
    fi

    log_info "Running: ${obs_cmd[*]}" | tee -a "$LOG_FILE"
    if "${obs_cmd[@]}" >>"$LOG_FILE" 2>&1; then
      log_info "OK: OBS element=${element} (START=${OBS_START} END=${OBS_END})" | tee -a "$LOG_FILE"
    else
      log_error "FAILED: OBS element=${element} (START=${OBS_START} END=${OBS_END})" 2>&1 | tee -a "$LOG_FILE"
      RC=1
    fi
  done
else
  log_info "RUN_OBS=0 → skipping OBS loop." | tee -a "$LOG_FILE"
fi

# -------------------------------
# Optional local experimental forecasts and matching observations
# -------------------------------
run_experimental_command() {
  local label="$1"
  shift
  if [[ "${DRY_RUN:-0}" == 1 ]]; then
    log_info "DRY_RUN: $*" | tee -a "$LOG_FILE"
  elif "$@" >>"$LOG_FILE" 2>&1; then
    log_info "OK: $label" | tee -a "$LOG_FILE"
  else
    log_error "FAILED: $label (see $LOG_FILE)" 2>&1 | tee -a "$LOG_FILE"
    RC=1
  fi
}

# The daily target date is yesterday UTC. APRFC's file for that date covers
# (BASE_DATE-1) 12Z through BASE_DATE 12Z, allowing an extra day for QC.
# Status is a separate job so a missing precipitation CSV cannot prevent it.
if [[ "$REGION" == alaska ]]; then
  aprfc_options=("${STORAGE_ARGS[@]}")
  [[ -z "${APRFC_ARCHIVE_ROOT:-}" ]] || aprfc_options+=(--archive-root "$APRFC_ARCHIVE_ROOT")
  if [[ "$RUN_APRFC" == 1 ]]; then
    aprfc_cmd=(python run_aprfc_archiver.py "${aprfc_options[@]}" --skip-status
               --precip-units "${APRFC_PRECIP_UNITS:-in}")
    if [[ -n "${GLOBAL_START:-}" ]]; then
      aprfc_cmd+=(--start "$GLOBAL_START" --end "$GLOBAL_END")
    else
      aprfc_cmd+=(--date "$BASE_DATE")
    fi
    run_experimental_command "APRFC precipitation" "${aprfc_cmd[@]}"
  fi
  if [[ "$RUN_APRFC_STATUS" == 1 ]]; then
    run_experimental_command "APRFC current gauge-status snapshot" \
      python run_aprfc_archiver.py "${aprfc_options[@]}" --status-only
  fi
fi

if [[ "$RUN_NDFD_EXP" == 1 ]]; then
  exp_cmd=( python import_ndfd_experimental.py "${REGION_ARGS[@]}"
            --input-dir "$NDFD_EXP_INPUT_DIR" --archive-root "$NDFD_EXP_ARCHIVE_ROOT"
            --allow-empty --apply )
  [[ "$NDFD_EXP_RECURSIVE" == 0 ]] || exp_cmd+=(--recursive)
  [[ "$NDFD_EXP_REPLACE_CONFLICTS" == 0 ]] || exp_cmd+=(--replace-conflicts)
  [[ -z "${NDFD_EXP_STATION_CSV:-}" ]] || exp_cmd+=(--station-csv "$NDFD_EXP_STATION_CSV")
  run_experimental_command "experimental NDFD import" "${exp_cmd[@]}"
fi

if [[ "$RUN_OBS_EXP" == 1 || "$RUN_OBS_12HR" == 1 ]]; then
  if [[ -n "${GLOBAL_START:-}" && -n "${GLOBAL_END:-}" ]]; then
    EXP_OBS_START="$GLOBAL_START"
    EXP_OBS_END="$GLOBAL_END"
  else
    EXP_OBS_START="$(date -u -d "${BASE_DATE} -$((OBS_EXP_LOOKBACK_DAYS-1)) days 00:00" +%Y%m%d%H%M)"
    EXP_OBS_END="$(date -u -d "${BASE_DATE} +1 day 00:00" +%Y%m%d%H%M)"
  fi
  # These run even if there is no new file or the import reports a failure:
  # full daily observation periods do not require any forecast archives.
  for profile in experimental 12hr; do
    [[ "$profile" != experimental || "$RUN_OBS_EXP" == 1 ]] || continue
    [[ "$profile" != 12hr || "$RUN_OBS_12HR" == 1 ]] || continue
    for element in maxt mint minrh; do
      exp_obs_cmd=( python run_obs_forecast_windows.py "${REGION_ARGS[@]}"
                    --profile "$profile" --archive-root "$NDFD_EXP_ARCHIVE_ROOT"
                    --start "$EXP_OBS_START" --end "$EXP_OBS_END"
                    --elements "$element" --allow-empty --apply )
      [[ "$OBS_EXP_REPLACE_CONFLICTS" == 0 ]] || exp_obs_cmd+=(--replace-conflicts)
      run_experimental_command "observations profile=$profile element=$element" "${exp_obs_cmd[@]}"
    done
  done
fi

exit "$RC"
