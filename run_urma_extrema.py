"""Derive daily temperature extrema from archived hourly URMA temperatures."""
import argparse
from pathlib import Path

import fsspec
import pandas as pd

from urma_surface import temperature_extrema

KEYS = ['station_id', 'window_start', 'window_end']


def archive_path(root, element, month, local):
    if local:
        return str(Path(root)/'urma'/element/f'{month}_archive.parquet')
    return f'{str(root).rstrip("/")}/{month}_urma_{element}_archive.parquet'


def process_range(root, start, end, *, local=True, now=None):
    """Read across month boundaries; partition results by their endpoint month."""
    start, end = pd.to_datetime(start, utc=True), pd.to_datetime(end, utc=True)
    if start > end:
        raise ValueError('start must not be after end')
    frames = []
    for month in pd.period_range((start-pd.Timedelta(hours=18)).tz_localize(None), end.tz_localize(None), freq='M'):
        path = archive_path(root, 'temp2m', month.strftime('%Y_%m'), local)
        fs, name = fsspec.core.url_to_fs(path)
        if fs.exists(name):
            with fs.open(name, 'rb') as source:
                frames.append(pd.read_parquet(source))
        else:
            print(f'URMA temperature source missing: {path}')
    data = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
    outputs = temperature_extrema(data, start, end, now=now)
    for element, frame in outputs.items():
        if frame.empty:
            print(f'URMA {element}: no completed windows with temperature samples')
            continue
        print(f'URMA {element}: {len(frame)} station-windows; {int(frame.coverage_ok.sum())} complete')
        for month, batch in frame.groupby(frame.valid_time.dt.strftime('%Y_%m')):
            path = archive_path(root, element, month, local)
            fs, name = fsspec.core.url_to_fs(path)
            if fs.exists(name):
                with fs.open(name, 'rb') as source:
                    previous = pd.read_parquet(source)
                batch = pd.concat([previous, batch], ignore_index=True)
            batch = batch.drop_duplicates(KEYS, keep='last').reset_index(drop=True)
            parent = str(Path(name).parent) if local else name.rsplit('/', 1)[0]
            fs.makedirs(parent, exist_ok=True)
            # Errors propagate to cron. Locally install a complete file by rename.
            target = name+'.tmp' if local else name
            try:
                with fs.open(target, 'wb') as destination:
                    batch.to_parquet(destination, index=False)
                if local:
                    Path(target).replace(name)
            finally:
                if local and fs.exists(target):
                    fs.rm(target)
            print(f'Saved {path}')
    return outputs


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--start', required=True, help='First UTC window endpoint, inclusive')
    parser.add_argument('--end', required=True, help='Last UTC window endpoint, inclusive')
    parser.add_argument('--region', choices=['alaska', 'hawaii', 'ak', 'hi'], default='alaska')
    parser.add_argument('--local', action='store_true')
    parser.add_argument('--archive-root', help='Local model directory, or URMA S3 prefix')
    args = parser.parse_args()
    import archiver_config as config
    config.configure_region(args.region)
    root = args.archive_root or (config.MODEL_DIR if args.local else config.S3_URLS['urma'])
    process_range(root, args.start, args.end, local=args.local)


if __name__ == '__main__':
    main()
