# URMA surface analyses and derived temperature extremes

The daily model loop now archives these URMA fields:

| Element | GRIB field | Archived value | Units |
| --- | --- | --- | --- |
| `Wind` | 10 m WIND, WDIR, GUST analysis fields | `wind_speed_kt`, `wind_dir_deg`, `wind_gust_kt` | knots, degrees |
| `Gust` | `GUST:10 m above ground` | `wind_gust_kt` | knots |
| `temp2m` | `TMP:2 m above ground` | `temp_2m_f` | Fahrenheit |
| `dewpoint2m` | `DPT:2 m above ground` | `dewpoint_2m_f` | Fahrenheit |
| `rh` | Matching 2 m TMP and DPT | `rh` | percent |

URMA is now sampled every hour rather than every three hours, including wind.
Existing wind files remain compatible; reruns retain the latest duplicate.
Hourly coverage increases download/processing work. No historical backfill occurs
simply by updating production. All URMA elements use the same fresh regional
station discovery as observations, with no active-status, network, observed-variable,
or Alaska STATE restriction. Alaska's two bounding boxes cover mainland/offshore
stations and the western Aleutians; returned coordinates are validated locally.
Inactive stations and listings with missing STATE tags are retained. An old
active-only metadata CSV is not reused for URMA. Other models' station discovery
is unchanged. Alaska uses
`akurma`; Hawaii retains the existing `hiurma` URL routing. Both supplied indices
have been checked for the required fields. The Hawaii December 1, 2026 06Z
production file was also downloaded and decoded for wind/gust, temperature,
dewpoint, and RH on its 225-by-321 grid.

The live subset-download and station-extraction path was checked at a test point
near PHNL: wind 9.72 kt, direction 68 degrees, gust 16.76 kt, temperature 75.56 F,
dewpoint 68.45 F, and RH 78.61%. Combined-wind and dedicated-gust outputs agreed.
The station mapping cache was reused across all five elements, and an out-of-grid
test location was excluded. These checks used temporary storage, not production
archives. Hawaii-specific regressions also cover hourly URLs, byte ranges from
the supplied index, wrapped longitudes, regional output roots, cross-month
extrema, and daily orchestration. MaxT/MinT retain the same UTC windows as the
existing Hawaii observation workflow; they are not Hawaii-local calendar days.

For all URMA fields, the downloader requests exact byte ranges from the `.idx`.
The wind subset explicitly includes WIND, WDIR, and GUST at 10 m. In the supplied
index these three messages total 8,200,170 bytes, versus more than 39 MB for the
full file. The wind archive includes gusts; the separate `gust` archive remains
available for consumers using that directory. Missing required wind messages
fail extraction rather than silently dropping speed, direction, or gust.
Temperature/dewpoint use the exact Kelvin offset (273.15). RH is calculated
from unrounded colocated T/Td on matching grids at the same analysis time using
100 es(Td)/es(T), with es(Tc)=6.112 exp(17.67 Tc/(Tc+243.5)). This is RH relative
to liquid water, including at freezing temperatures; results are clipped to
0–100%. It is not an independently supplied URMA RH analysis. Missing values
remain missing. Missing required fields, wrong units, or mismatched grids/times
fail the current extraction rather than producing a mislabeled value.

Local outputs are `model/urma/<element>/YYYY_MM_archive.parquet`, with the
folder `gust` in lowercase. Instantaneous analyses have `init_time=valid_time`
and `forecast_hour=0`. Existing S3 outputs retain the naming convention
`<URMA-prefix>/YYYY_MM_urma_<element>_archive.parquet`.

## Reusable station grid mappings

Station indices are saved under the regional metadata directory,
`obs/urma_grid_indices/` (or `hawaii/obs/urma_grid_indices/`). This directory is
outside temporary download storage and survives cleanup, daily batches,
element changes, and Python restarts. Entries are keyed by the decoded grid
coordinate fingerprint, station ID, and station latitude/longitude. A changed
grid, moved station, or new station triggers fresh mapping automatically.
Removing a station from the current discovery does not extract it from cache.
The cache contains mappings, not a station-selection list.

For new mappings, a spatial tree replaces per-station whole-grid scans. It uses
the same maximum latitude/longitude difference metric and first-cell tie rule
as the legacy lookup, preserving grid-point choices for unchanged stations and
grids. Extraction selects all station values from each decoded field in one array
operation. Console logs show whether mappings were computed or reused. No
manual cache setup is needed; deleting this cache forces a rebuild, without
changing archive files. Reprocessing older dates adds the newly discovered sites
and retains the normal latest-record duplicate policy.

## Temperature extremes

After hourly temperature archiving, the daily wrapper runs `run_urma_extrema.py`.
It recalculates two UTC days of window endpoints: the daily target date and the
preceding date, reading adjacent monthly source archives when needed. It uses
already archived temperatures; hourly downloads still cover only the daily run's
requested range. It runs only when URMA is selected in `MODELS` and
can be disabled using `RUN_URMA_EXTREMA=0`. A failed temperature job skips the
derivation; derivation failures return nonzero while subsequent jobs continue.

| Product | UTC window | Local output |
| --- | --- | --- |
| `maxt` | [12Z, next-day 06Z) | `model/urma/maxt/YYYY_MM_archive.parquet` |
| `mint` | [00Z, 18Z) | `model/urma/mint/YYYY_MM_archive.parquet` |

These match the existing Synoptic MaxT/MinT archiver's 18-hour windows, rather
than the separate experimental twelve-hour observation products. The endpoint
is excluded, so an 18-hour period requires exactly eighteen finite hourly samples.
All eighteen must be present for `maxt`/`mint` to contain a verification value.
Sparse windows retain `sampled_extreme`, `sample_count`, `expected_count=18`,
and `coverage_ok=False`; their `maxt`/`mint` is NaN. Windows without any finite
samples are omitted. Future window endpoints are excluded. No interpolation
fills gaps, and old three-hourly archives cannot establish hourly completeness.

Rows preserve `window_start`, `window_end`, `window_hours`, `date` (start date),
`temp_units`, and `statistic`. For derived analysis windows, `valid_time` and
`init_time` both mean the window endpoint, and `forecast_hour=0`; they do not
represent a forecast issuance. Monthly files are partitioned by that endpoint.
A MaxT window starting November 30 therefore belongs in the December file if it
ends December 1. Verification must use the stored window bounds/start date;
a date-only join on the endpoint would assign MaxT to the wrong day. Adding
these as observation-source options in the verification app is separate work.

Hourly sampled extremes can miss maxima/minima between analyses and must not
be described as exact observed daily extremes. URMA itself is a gridded analysis.

## Backfills and production update

After updating the archiver, the existing daily launcher collects the new fields
when URMA is enabled. It needs no new dependency beyond the existing model
archiver environment. Keep the existing source-storage and regional settings.
Check a production day and its daily log before routine use.

For a manual backfill, first archive all required hourly temperatures, including
at least eighteen hours before the first requested extrema endpoint:

```sh
python run_model_archiver.py --model urma --element temp2m --start 2026-11-30 --end 2026-12-03 --local
python run_urma_extrema.py --start 2026-12-01 --end 2026-12-03 --local
```

Start/end in the extrema command select window endpoints inclusively; a date-only
end means 00Z at the start of that date. Use an explicit time to include later
endpoints that day. Use `--region hawaii` for Hawaii. For other hourly fields,
use `--element Gust`, `--element dewpoint2m`, or `--element rh` with the model
runner. Omit `--local` to use existing configured S3 locations. The extrema
runner accepts `--archive-root` (a model directory locally or the URMA S3 prefix).
Do not run manual writes concurrently with cron against the same monthly files.

For the full backfill since May 2026, activate the production archiver environment
and run from the repository root:

```sh
bash run_urma_backfill.sh --start 2026-05-01 --region alaska --local
```

This processes one month at a time through 00Z of the current UTC date (all
completed UTC days), including wind, gust, temperature, dewpoint, RH, and derived
MaxT/MinT. Each monthly batch fetches eighteen hours of preceding analyses so
May 1 extrema and month boundaries have their source samples. The script stops
on a failed command; rerunning safely replaces duplicate analysis keys. It uses
the daily launcher's regional `daily_archives.lock`; use the same `LOG_DIR`
setting as cron if customized. Daily jobs cannot write while this backfill holds
the lock. A long backfill may therefore cause scheduled invocations to skip;
coordinate its timing with Craig. Historical availability still determines which
hours can be retrieved. Extrema remain flagged where required hours are missing.

Use `--end 2026-12-11` to set a fixed ending boundary at 00Z, or omit `--local`
for the existing configured S3 outputs. Preview commands with
`DRY_RUN=1 bash run_urma_backfill.sh --start 2026-05-01 --region alaska --local`.
