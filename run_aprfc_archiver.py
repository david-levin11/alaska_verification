"""Archive APRFC daily point precipitation and current gauge-status snapshots."""
import argparse
from contextlib import nullcontext
from pathlib import Path
import sys

import pandas as pd

from aprfc_archive import Archive, archive_precipitation, archive_status, utc


def endpoint_dates(start, end):
    """Select daily file endpoints in the half-open UTC range [start, end)."""
    def timestamp(value):
        text = str(value)
        return pd.to_datetime(text, format='%Y%m%d%H%M', utc=True) if text.isdigit() and len(text) == 12 else utc(value)
    start, end = timestamp(start), timestamp(end)
    if start >= end:
        raise ValueError('start must be earlier than end')
    endpoints = pd.date_range(start.normalize(), end.normalize(), freq='D')+pd.Timedelta(hours=12)
    return endpoints[(endpoints >= start) & (endpoints < end)]


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--date', help='UTC date of the ending 12Z; default: yesterday UTC')
    parser.add_argument('--start', help='First UTC file endpoint, inclusive (ISO or YYYYmmddHHMM)')
    parser.add_argument('--end', help='Last UTC file endpoint, exclusive')
    parser.add_argument('--local', action='store_true')
    parser.add_argument('--archive-root', help='Dedicated APRFC root; defaults to model/aprfc or the APRFC S3 prefix')
    parser.add_argument('--precip-units', choices=['unknown', 'in', 'mm'], default='unknown',
                        help='Source units, without conversion; unknown until confirmed with APRFC')
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument('--skip-status', action='store_true', help='Only archive precipitation')
    modes.add_argument('--status-only', action='store_true', help='Snapshot the current status page/feed only')
    args = parser.parse_args(argv)
    if bool(args.start) != bool(args.end) or (args.date and args.start):
        parser.error('use --date or both --start and --end')
    if args.status_only and (args.date or args.start):
        parser.error('status snapshots use actual retrieval time, not a historical date')
    if args.status_only:
        dates = []
    elif args.start:
        dates = endpoint_dates(args.start, args.end)
        if len(dates) == 0:
            parser.error('range contains no daily 12Z file endpoints')
    else:
        date = utc(args.date).normalize() if args.date else pd.Timestamp.now(tz='UTC').normalize()-pd.Timedelta(days=1)
        dates = [date]
    root = args.archive_root
    if root is None:
        import archiver_config as config
        root = str(Path(config.MODEL_DIR)/'aprfc') if args.local else config.S3_URLS['obs'].rstrip('/').rsplit('/', 1)[0]+'/aprfc'
    archive = Archive(root)
    lock = nullcontext()
    if '://' not in str(root):
        from filelock import FileLock
        Path(root).mkdir(parents=True, exist_ok=True)
        lock = FileLock(str(Path(root)/'.aprfc.lock'), timeout=0)
    rc = 0
    with lock:
        for date in dates:
            try:
                archive_precipitation(archive, date, units=args.precip_units)
            except Exception as exc:
                print(f'FAILED: APRFC precipitation ending {date:%Y-%m-%d} 12Z: {type(exc).__name__}: {exc}', file=sys.stderr)
                rc = 1
        if not args.skip_status:
            try:
                archive_status(archive)
            except Exception as exc:
                print(f'FAILED: APRFC current gauge-status snapshot: {type(exc).__name__}: {exc}', file=sys.stderr)
                rc = 1
    return rc


if __name__ == '__main__':
    raise SystemExit(main())
