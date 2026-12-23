# Repairing Alaska forecast archives

Run these commands from the archiver directory with your usual Python environment.
Use a single writer per archive root. Start with a copy of your local archive.
The default is a read-only audit of monthly Parquet files. It does not check NOAA
availability, fetch station metadata, or download forecasts. Add `--apply` to repair.
Dates are inclusive UTC days. Omitting `--end` selects one day.

## Check the 07Z snowfall gap

```powershell
python backfill.py --model nbm --element snow24hr --start 2026-12-21 --cycles 7 --leads 89 --verbose
```

A complete archive reports 0/1 missing. To repair that exact grid, repeat with
`--apply`. Repeat the audit to confirm the count returns to zero.

## Fill newly archived MaxT cycles

```powershell
python backfill.py --model nbm --element maxt --start 2026-12-01 --end 2026-12-21 --cycles 6 18
python backfill.py --model nbmqmd --element maxt --start 2026-12-01 --end 2026-12-21 --cycles 6 18
```

Omit `--cycles` and `--leads` to check the entire current schedule. Core fields
use 01/07/13/19Z. QMD, HRRR, RRFS and REFS use 00/06/12/18Z. Schedules and
station inventories can differ on historical dates. Review the audit first.

## Repair a source member or a derived REFS case

```powershell
python backfill.py --model rrfsens --element precip6hr --start 2026-11-30 --cycles 18 --members m003 --leads 15 --verbose
python backfill.py --model refs --element precip6hr --start 2026-12-01 --cycles 0 --leads 9 --verbose
```

The first example checks F015 and its cumulative F009 endpoint. For F006 the
initial total is sufficient. F003 is needed for F009 and has no six-hour value.
The second example checks incomplete or absent derived rows. It plans current
and six-hour-lagged sources, including November 30 at 18Z. It retrieves only
missing source grids and recomputes the selected incomplete cases. Complete
derived cases are skipped. To check sources independently, select `hrrr`,
`rrfs` (control), or `rrfsens` (m001 through m005). REFS uses HRRR through
source F048 and RRFS through F060. Standalone RRFS control extends to F084.

## Storage and validation

- Defaults are `model` and `derived/refs` relative to the working directory.
  Override with `--archive-root` and, for REFS, `--output-root`. Pass both when
  testing a separate REFS archive. The roots can be local or S3. An explicit
  S3 model root points to the prefix containing model names, e.g.
  `--archive-root s3://alaska-verification --aws-profile default`. Existing nested
  paths take precedence over the flat monthly S3 layout. New S3 sources use
  the flat layout. To write derived data to S3 specify its output root explicitly.
- `--region hawaii` uses Hawaii paths and omits snow and HRRR. For REFS, match
  the original threshold recipe with `--threshold-config` and use
  `--allow-incomplete` only for archives built with that setting.
- Source coverage checks valid times, station coverage, member identity and
  required non-null fields. Existing cycles use the union of stations seen
  in that cycle. A station absent at every lead cannot be inferred. Entirely
  absent cycles use configured station metadata. Existing non-null values
  take priority. Duplicate source keys stop the repair. A repaired cumulative
  endpoint can also update the following six-hour interval.
- Each changed source day checkpoints to its monthly file. Local writes use a
  temporary file and replacement. S3 updates rewrite whole monthly objects.
  POSIX runs coordinate with the daily wrapper using its log lock. Windows
  and different hosts must be scheduled separately. Keep a backup.
- The CLI returns nonzero on unresolved source gaps or failed processing.
  Failed historical coverage can reflect a missing source product or a changed
  station inventory. Inspect the reported cycle, member and lead before retrying.

## Scheduled recovery

No cron change is required after deployment. Each operational source job
keeps successful grids and retries failed leads only, after 2, 4 and 8 seconds.
RRFS member queues are independent. The source CLI returns 3 after writing
available data if gaps remain. Cron still attempts derived cases and records
a failing overall status. A hard source failure skips the affected derived
element. Batch REFS `--recover` rereads the source archives for cases with a
missing member or transient read failure. Isolated station gaps retain their
normal completeness flags. Use the backfill utility to fetch historical
source gaps outside the cron lookback. The daily script never starts a
historical backfill automatically.

## Reading backfill progress

Each month shows the number processed and remaining, elapsed time and an
estimate based on average time per processed month. Partial months and
months with few gaps can make early estimates optimistic.

With `--apply`, each daily source checkpoint prints the file path, existing
rows, additions, changed existing rows and total rows. Extraction counts
include rows already present. After the last checkpoint for a source month,
backfill rereads the saved Parquet file and checks row count and requested
grid coverage. REFS reports derived cases separately from source grids.
Unresolved repairs produce a nonzero exit status. Complete source months
skip downloads and writes. Without `--apply`, the summary counts gaps only.
