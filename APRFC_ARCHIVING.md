# APRFC point precipitation and gauge status

`run_aprfc_archiver.py` preserves APRFC's published six-hour and 24-hour point
precipitation reports as a separate observation source. It also saves current
gauge-status snapshots for a future optional verification mask. It does not
change existing observations, reject gauges based on the status list, or add
verification-app controls.

## Six-hour consistency screening

APRFC confirmed that the six-hour amounts should sum to the daily total when
all reports are present. Daily totals receive greater scrutiny; missing six-hour
messages can coexist with a valid complete daily report. The archiver therefore
adds a separate verification value rather than editing the published amounts.

| Situation | Six-hour verification eligibility |
| --- | --- |
| All four reports present and sum agrees with daily total within tolerance | Keep all four |
| Daily total is exactly zero and any six-hour report is positive | Exclude positive reports; keep explicitly reported zeros |
| Positive daily total disagrees with four complete reports beyond tolerance | Exclude all four |
| Incomplete six-hour coverage and available sum exceeds daily total beyond tolerance | Exclude all available six-hour reports |
| Incomplete coverage without a contradiction | Keep valid available reports; missing reports stay missing |
| Daily report missing or invalid | Keep valid six-hour reports, marked as lacking a daily reference |

The default tolerance is **0.025 inches**, allowing for five independently
rounded hundredth-inch values (four six-hour reports and one daily total).
Decimal arithmetic makes the tolerance boundary exact. The zero-daily rule
applies even to a positive six-hour amount smaller than this tolerance.

Both products include `verification_precip_total`, `verification_eligible`, and
`verification_qc_reason`. Excluded reports have a missing verification value;
`precip_total`, `source_value`, and the raw CSV remain unchanged. Valid daily
totals remain eligible regardless of six-hour disagreement. These flags are
our consistency screen, not an additional APRFC-issued QC endorsement.

Context fields include `six_hour_valid_count`, `six_hour_reported_sum`,
`daily_precip_total`, `six_hour_sum_minus_24hr`, `precip_consistency_status`,
and `consistency_tolerance`. The sum includes only valid available reports;
it is missing if none exist. The difference can represent a partial sum, so
consult the report count. It is missing when no six-hour reports or no daily
reference exist. Missing reports are never filled from a residual.

Future verification readers should use `verification_precip_total` and require
`verification_eligible=True`. The existing application is not changed here.
Rerun previously archived source dates to populate these new fields; older rows
without screening fields must not be interpreted as having passed this screen.

## Daily scheduling and period dates

The Alaska daily wrapper enables APRFC precipitation and status archiving when
observations are enabled. `RUN_APRFC` and `RUN_APRFC_STATUS` override these jobs
independently; both are skipped for Hawaii. They follow `SOURCE_STORAGE`, or
use a dedicated local/S3 root supplied by `APRFC_ARCHIVE_ROOT`.

At noon Alaska time on December 21, the default daily target is December 20 UTC.
APRFC's `20261220.csv` covers **December 19 12Z through December 20 12Z**.
The wrapper archives that file, allowing an extra day for QC publication. A
dated invocation such as `bash run_daily_archives.sh 2026-12-20` selects that
same APRFC file. A missing file is reported as a failure, without substituting
another date; other archive jobs and the status snapshot still run.

With explicit wrapper `--start`/`--end`, APRFC selects daily file endpoints at
12Z in the half-open UTC range `[start, end)`. It archives the complete selected
files, including their six-hour periods. This can include a six-hour endpoint
before the requested start, since the file also represents a complete daily
period. It does not invent rolling 24-hour reports at 00Z, 06Z, or 18Z.

The status snapshot always uses the actual UTC retrieval timestamp. Its date
is independent of the lagged precipitation target or backfill dates. The source
status-change dates are retained as strings with their original precision;
they are not used to infer historical mask validity.

## Storage and observation schema

Default local root: `model/aprfc/`. Default cloud root:
`s3://alaska-verification/aprfc/`. `--archive-root` always means this dedicated
APRFC root, rather than the parent model directory. The layout is the same
within either root:

- `precip6hr/YYYY_MM_archive.parquet`
- `precip24hr/YYYY_MM_archive.parquet`
- `raw/precip/YYYYmmdd/<sha256>.csv`, with retrieval/source metadata sidecars
- `status/YYYY_MM/<UTC-retrieval-timestamp>.parquet`
- `raw/status/YYYYmmdd/<timestamp>_<sha256>.html` and `.json`, with sidecars

Precipitation partitions use each record's **window endpoint month**. A daily
file ending December 1 therefore places its November six-hour endpoints in the
November partition. Each record includes:

| Fields | Meaning |
| --- | --- |
| `stid`, `station_id`, `source_station_id` | APRFC station ID, preserved without alias guessing |
| `start_time`, `window_start`, `nominal_start_time` | Exact UTC accumulation start |
| `end_time`, `window_end`, `nominal_end_time`, `valid_time` | Exact UTC accumulation end |
| `accum_hours`, `window_hours`, `step_hours` | Six or 24 hours; daily reports occur only at 12Z |
| `precip_total` | Reported nonnegative finite numeric amount |
| `source_value`, `value_status` | Original CSV value and parsing status |
| `precip_units` | `in` (inches), confirmed APRFC source units |
| `source_file_date`, `source_published_at`, `retrieved_at` | File endpoint date, published timestamp, and actual retrieval time |
| `source_url`, `raw_source_path` | Traceable source and retained original |

All observation timestamps are timezone-aware UTC. There are no fabricated
forecast initialization times. Coordinates are not supplied in these CSVs;
station metadata/alias matching belongs in the future verification integration.
The schema retains the existing observation archiver's `stid`, `precip_total`,
`accum_hours`, `start_time` and `end_time` conventions and adds explicit window
aliases for future readers. There is no Synoptic token requirement.

Blank values remain missing. Unrecognized text, negative numbers and nonfinite
numbers retain their original text but have a missing numeric value and a
parsing flag. Trace conventions are not guessed. Published daily totals and
six-hour values are archived independently even when they disagree. APRFC
amounts are in inches, and both the standalone command and daily wrapper
default to `precip_units=in`. Amounts are stored without conversion; no unit
override is needed. If files were archived with the earlier `unknown` label,
rerunning those source dates updates their records to inches.

Reruns replace matching station/window records. A revised source file replaces
the full membership of that file, including removing a station that disappeared
from the revision; raw revisions remain available. Invalid source formats leave
existing precipitation partitions intact. Missing values are kept as rows so
absence cannot silently become zero precipitation.

Status snapshots retain all supplied entries, including operational and
questionable statuses, source dates, gauge type, seasonal flags, notes and the
complete original JSON record. QPF pseudopoints are flagged, not discarded.
Every retrieval gets a separate complete snapshot, including an empty list,
so removals and recoveries are preserved. A station absent from a snapshot is
not automatically good or bad. If the feed cannot be read, the saved page alone
does not count as a successful status snapshot; the command exits nonzero.

## Commands (Bash or PowerShell)

Activate the usual archiver Python environment and run from the repository.
The existing dependencies include pandas, requests, fsspec, PyArrow and filelock;
S3 additionally uses the existing s3fs configuration/credentials.
The public status page currently loads JSON from `script.google.com`, which
redirects to `script.googleusercontent.com`; production needs HTTPS access to
those hosts as well as `www.weather.gov`. No Google sign-in is used. The feed
URL is discovered from the page each time instead of fixing a deployment ID
in configuration.

One lagged daily precipitation file, without a status retrieval:

```text
python run_aprfc_archiver.py --local --date 2026-12-20 --skip-status
```

Backfill files ending December 1 through December 20 inclusive:

```text
python run_aprfc_archiver.py --local --start 202612010000 --end 202612210000 --skip-status
```

Snapshot the current status page/feed:

```text
python run_aprfc_archiver.py --local --status-only
```

With no mode flags, the command archives yesterday UTC's precipitation file
and then snapshots the current status. Precipitation failures do not prevent
that status attempt; any failure makes the final exit status nonzero. Backfills
cannot reconstruct old status snapshots from today's page. Fetch historical
precipitation before the reported 30-day public retention expires; longer
history requires another source from APRFC.

Local standalone runs take a root-level lock; the daily wrapper also holds its
existing regional lock. Avoid concurrent independent writers to the same S3
root because monthly files are read/modify/write objects. Local files are
installed by rename after complete writes. Raw source files remain separate
from all existing observation archives.
