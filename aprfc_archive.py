"""Preserve APRFC point precipitation reports and observed gauge-status snapshots."""
import csv
from decimal import Decimal
import hashlib
from io import StringIO
import json
import math
from pathlib import Path
import re
from uuid import uuid4

import fsspec
import pandas as pd

from download_retry import get_with_retry

PRECIP_URL = 'https://www.weather.gov/source/aprfc/pointQPE/{date}.csv'
STATUS_URL = 'https://www.weather.gov/aprfc/precipGaugeStatus'
PRECIP_COLUMNS = ['Station ID', '24-Hr QPE', '12-18Z QPE', '18-00Z QPE',
                  '00-06Z QPE', '06-12Z QPE']
# Five independently rounded hundredth-inch values can differ by 0.025 in.
CONSISTENCY_TOLERANCE = Decimal('0.025')


def utc(value):
    return pd.to_datetime(value, utc=True)


def screen_precipitation(frame):
    """Add verification fields without editing published amounts or filling gaps.

    This is our cross-duration consistency screen, not an APRFC-issued QC flag.
    A zero daily total contradicts any positive 6h report, even below the
    rounding tolerance. Missing daily totals leave valid 6h reports unchecked.
    """
    frame = frame.copy()
    frame['verification_precip_total'] = frame.precip_total
    frame['verification_eligible'] = frame.value_status.eq('reported')
    frame['verification_qc_reason'] = 'missing_or_invalid_value'
    for _, station in frame.groupby(['station_id', 'source_file_date']):
        daily = station.loc[station.accum_hours.eq(24)].iloc[0]
        six = station.loc[station.accum_hours.eq(6)]
        valid = six.loc[six.value_status.eq('reported')]
        count = len(valid)
        total = sum((Decimal(value) for value in valid.source_value), Decimal(0))
        has_daily = daily.value_status == 'reported'
        daily_total = Decimal(daily.source_value) if has_daily else None
        difference = total-daily_total if has_daily and count else None
        if not has_daily:
            status = 'missing_daily_reference'
        elif daily_total == 0 and total > 0:
            status = 'daily_zero_conflict'
        elif count == 4:
            status = 'consistent' if abs(difference) <= CONSISTENCY_TOLERANCE else 'complete_mismatch'
        elif count and difference > CONSISTENCY_TOLERANCE:
            status = 'partial_exceeds_daily'
        else:
            status = 'incomplete'
        context = dict(six_hour_valid_count=count,
            six_hour_reported_sum=float(total) if count else float('nan'),
            daily_precip_total=float(daily_total) if has_daily else float('nan'),
            six_hour_sum_minus_24hr=float(difference) if difference is not None else float('nan'),
            precip_consistency_status=status, consistency_tolerance=float(CONSISTENCY_TOLERANCE))
        for name, value in context.items():
            frame.loc[station.index, name] = value
        if has_daily:
            frame.loc[daily.name, 'verification_qc_reason'] = 'reported_24hr'
        for index, row in valid.iterrows():
            reason = status
            eligible = True
            if status == 'daily_zero_conflict':
                eligible = row.precip_total == 0
                reason = 'daily_zero_reported_zero' if eligible else 'positive_6hr_with_zero_24hr'
            elif status in ('complete_mismatch', 'partial_exceeds_daily'):
                eligible = False
            frame.loc[index, 'verification_eligible'] = eligible
            frame.loc[index, 'verification_qc_reason'] = reason
            if not eligible:
                frame.loc[index, 'verification_precip_total'] = float('nan')
    frame['six_hour_valid_count'] = frame.six_hour_valid_count.astype('int64')
    return frame


def parse_precip(raw, file_date, retrieved_at, source_url, *, units='in'):
    """Preserve independent reported totals; never derive 24h from 6h values."""
    text = raw.decode('utf-8-sig')
    lines = text.splitlines()
    match = re.fullmatch(r'24-Hr QPE from (\d{8}) 12[zZ] - (\d{8}) 12[zZ]', lines[0].strip())
    if not match:
        raise ValueError('Unrecognized APRFC precipitation period header')
    start, end = [pd.to_datetime(d, format='%Y%m%d', utc=True)+pd.Timedelta(hours=12)
                  for d in match.groups()]
    if end-start != pd.Timedelta(days=1) or end.date() != utc(file_date).date():
        raise ValueError('APRFC header does not match requested 12Z endpoint date')
    saved = re.fullmatch(r'Date Saved: (\d{8}) (\d{2}:\d{2})[zZ]', lines[1].strip())
    if not saved:
        raise ValueError('Missing APRFC publication timestamp')
    published = pd.to_datetime(' '.join(saved.groups()), format='%Y%m%d %H:%M', utc=True)
    header = next((i for i, line in enumerate(lines) if line.startswith('Station ID,')), None)
    if header is None:
        raise ValueError('Missing APRFC CSV columns')
    reader = csv.DictReader(StringIO('\n'.join(lines[header:])))
    if reader.fieldnames != PRECIP_COLUMNS:
        raise ValueError(f'Unexpected APRFC CSV columns: {reader.fieldnames}')
    rows = []
    stations = set()
    for record in reader:
        station = record['Station ID'].strip()
        if not station or station in stations or None in record or any(v is None for v in record.values()):
            raise ValueError('Invalid or duplicate APRFC station row')
        stations.add(station)
        for column, hours, offset in [('24-Hr QPE', 24, 24),
                *[(column, 6, offset) for column, offset in zip(PRECIP_COLUMNS[2:], (6, 12, 18, 24))]]:
            raw_value = record[column].strip()
            try:
                amount = float(raw_value)
                flag = 'reported' if math.isfinite(amount) and amount >= 0 else 'invalid_numeric'
            except ValueError:
                amount = float('nan')
                flag = 'missing' if not raw_value else 'unrecognized'
            if flag != 'reported':
                amount = float('nan')
            window_end = start+pd.Timedelta(hours=offset)
            window_start = window_end-pd.Timedelta(hours=hours)
            rows.append(dict(stid=station, station_id=station, source_station_id=station,
                source='aprfc', element=f'precip{hours}hr', accum_hours=hours, step_hours=hours,
                start_time=window_start, end_time=window_end, valid_time=window_end,
                window_start=window_start, window_end=window_end, window_hours=hours,
                nominal_start_time=window_start, nominal_end_time=window_end,
                precip_total=amount, precip_units=units, source_value=raw_value, value_status=flag,
                source_column=column, source_file_date=end.strftime('%Y-%m-%d'),
                source_published_at=published, retrieved_at=utc(retrieved_at), source_url=source_url))
    if not rows:
        raise ValueError('APRFC precipitation CSV has no station rows')
    frame = screen_precipitation(pd.DataFrame(rows))
    return {element: batch.reset_index(drop=True) for element, batch in frame.groupby('element')}


def status_feed_url(html):
    """Find the GET feed actually used by the public page; do not execute JS."""
    active = re.sub(r'<!--.*?-->|/\*.*?\*/|^\s*//[^\n]*', '', html, flags=re.S | re.M)
    urls = re.findall(r"req\.open\(\s*['\"]GET['\"]\s*,\s*['\"](https://script\.google\.com/macros/s/[^'\"]+/exec)['\"]", active)
    if len(set(urls)) != 1:
        raise ValueError('Could not identify APRFC gauge-status JSON feed')
    return urls[0]


def parse_status(raw, retrieved_at, source_url):
    records = json.loads(raw.decode('utf-8-sig'))
    if not isinstance(records, list):
        raise ValueError('APRFC status feed must contain a JSON list')
    columns = ['station_id', 'stid', 'status', 'status_as_of_source', 'first_report_source',
               'name', 'wfo', 'owner', 'gauge_type', 'seasonal', 'notes', 'updates', 'is_pseudopoint',
               'snapshot_time', 'snapshot_date', 'source_url', 'source_record_json']
    rows = []
    for record in records:
        if not isinstance(record, dict) or not str(record.get('Location ID') or '').strip() or not record.get('Status'):
            raise ValueError('Invalid APRFC gauge-status record')
        station = str(record['Location ID']).strip()
        rows.append(dict(station_id=station, stid=station, status=str(record['Status']).strip().lower(),
            status_as_of_source=str(record.get('Status as of', '')),
            first_report_source=str(record.get('First Report', '')),
            name=str(record.get('Name', '')), wfo=str(record.get('WFO', '')),
            owner=str(record.get('longName', '')), gauge_type=str(record.get('Gauge Type', '')),
            seasonal=str(record.get('Seasonal', '')), notes=str(record.get('Notes', '')),
            updates=str(record.get('Updates', '')), is_pseudopoint=bool(re.fullmatch(r'QPF\d+', station)),
            snapshot_time=utc(retrieved_at), snapshot_date=utc(retrieved_at).strftime('%Y-%m-%d'),
            source_url=source_url, source_record_json=json.dumps(record, sort_keys=True)))
    return pd.DataFrame(rows, columns=columns)


class Archive:
    """A dedicated APRFC root; fsspec supports local, S3 and test memory stores.

    Monthly objects require one writer. The daily wrapper supplies its regional
    lock; standalone local runs additionally take a lock in this archive root.
    """
    def __init__(self, root):
        self.fs, self.root = fsspec.core.url_to_fs(str(root))
        self.root = self.root.rstrip('/')

    def path(self, relative):
        return self.root+'/'+relative

    def write(self, relative, data):
        path = self.path(relative)
        self.fs.makedirs(path.rsplit('/', 1)[0], exist_ok=True)
        if self.fs.protocol in ('file', 'local') or self.fs.protocol == ('file', 'local'):
            temporary = path+'.'+uuid4().hex+'.tmp'
            try:
                with self.fs.open(temporary, 'wb') as output:
                    output.write(data)
                Path(temporary).replace(path)
            finally:
                if self.fs.exists(temporary):
                    self.fs.rm(temporary)
        else:
            with self.fs.open(path, 'wb') as output:
                output.write(data)

    def raw(self, kind, date, body, extension, metadata, *, snapshot=False):
        digest = hashlib.sha256(body).hexdigest()
        prefix = utc(metadata['retrieved_at']).strftime('%Y%m%dT%H%M%S%fZ')+'_' if snapshot else ''
        relative = f'raw/{kind}/{date}/{prefix}{digest}.{extension}'
        self.write(relative, body)
        self.write(relative+'.json', json.dumps(dict(metadata, sha256=digest), indent=2).encode())
        return relative

    def precipitation(self, outputs, source_date):
        for element, frame in outputs.items():
            for month, batch in frame.groupby(frame.end_time.dt.strftime('%Y_%m')):
                relative = f'{element}/{month}_archive.parquet'
                path = self.path(relative)
                if self.fs.exists(path):
                    with self.fs.open(path, 'rb') as source:
                        previous = pd.read_parquet(source)
                    # A revised daily file replaces its complete membership as
                    # well as amounts, so removed gauges do not remain accepted.
                    previous = previous.loc[previous.source_file_date != source_date]
                    batch = pd.concat([previous, batch], ignore_index=True)
                batch = batch.drop_duplicates(['station_id', 'window_start', 'window_end'], keep='last')
                self.write(relative, batch.sort_values(['end_time', 'station_id']).to_parquet(index=False))
                print(f'Saved APRFC {element}: {len(batch)} records in {relative}')


def download(url, get=get_with_retry):
    response = get(url, timeout=60)
    response.raise_for_status()
    return response.content


def archive_precipitation(archive, date, *, units='in', get=get_with_retry, now=None):
    date = utc(date).strftime('%Y-%m-%d')
    url = PRECIP_URL.format(date=date.replace('-', ''))
    raw = download(url, get)
    retrieved = utc(now if now is not None else pd.Timestamp.now(tz='UTC'))
    # Save even an unexpected response for inspection before parsing it.
    raw_path = archive.raw('precip', date.replace('-', ''), raw, 'csv',
                           dict(source_url=url, retrieved_at=retrieved.isoformat()))
    outputs = parse_precip(raw, date, retrieved, url, units=units)
    for frame in outputs.values():
        frame['raw_source_path'] = raw_path
    archive.precipitation(outputs, date)
    return outputs


def archive_status(archive, *, get=get_with_retry, now=None):
    html = download(STATUS_URL, get)
    retrieved = utc(now if now is not None else pd.Timestamp.now(tz='UTC'))
    stamp = retrieved.strftime('%Y%m%dT%H%M%S%fZ')
    date = retrieved.strftime('%Y%m%d')
    meta = dict(page_url=STATUS_URL, retrieved_at=retrieved.isoformat())
    # Preserve the HTML even if the page's feed changes or is unavailable.
    page = archive.raw('status', date, html, 'html', meta, snapshot=True)
    url = status_feed_url(html.decode('utf-8-sig'))
    raw = download(url, get)
    raw_path = archive.raw('status', date, raw, 'json', dict(meta, source_url=url), snapshot=True)
    frame = parse_status(raw, retrieved, url)
    frame['raw_source_path'] = raw_path
    frame['raw_page_path'] = page
    # One complete snapshot per file preserves empty lists and removed sites;
    # it never implies a status for a historical precipitation date.
    relative = f'status/{retrieved:%Y_%m}/{stamp}.parquet'
    archive.write(relative, frame.to_parquet(index=False))
    print(f'Saved APRFC gauge status: {len(frame)} records in {relative}')
    return frame
