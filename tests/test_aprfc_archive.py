"""APRFC source preservation, UTC windows, revisions and current-only snapshots."""
import json

import pandas as pd
import pytest

from aprfc_archive import (Archive, PRECIP_COLUMNS, STATUS_URL, archive_precipitation,
                           archive_status, parse_precip, parse_status, status_feed_url)
from run_aprfc_archiver import endpoint_dates, main

CSV = ('24-Hr QPE from 20261130 12z - 20261201 12z\n'
       'Date Saved: 20261201 18:40z\n\n'+','.join(PRECIP_COLUMNS)+'\n'
       'EDFA2,0.00,0.00,0.00,0.10,0.00\n'
       'SHLA2,0.26,0.17,0.09,0.00,\n').encode()
FEED = 'https://script.google.com/macros/s/example/exec'
HTML = ("<!-- page -->\n// req.open('GET','https://script.google.com/macros/s/old/exec');\n"
        f"req.open('GET','{FEED}');").encode()
STATUS = [dict(Status='Bad', **{'Location ID':'AGKA2','Status as of':'2026-11-15T09:00:00.000Z',
                              'Notes':'Gauge underreporting due to winter conditions',
                              'Gauge Type':'Unheated Tipping'}),
          dict(Status='Operational', **{'Location ID':'SHLA2'}),
          dict(Status='Questionable', **{'Location ID':'QPF123'})]
NOW = pd.Timestamp('2026-12-02T21:00Z')


class Response:
    def __init__(self, body): self.content = body
    def raise_for_status(self): pass


def get(url, **kwargs):
    return Response(HTML if url == STATUS_URL else json.dumps(STATUS).encode() if url == FEED else CSV)


def test_source_windows_amounts_and_missing_values():
    outputs = parse_precip(CSV, '2026-12-01', NOW, 'source')
    daily, six = outputs['precip24hr'], outputs['precip6hr']
    row = daily.iloc[0]
    assert row.stid == row.station_id == row.source_station_id == 'EDFA2'
    assert row.window_start == row.start_time == pd.Timestamp('2026-11-30T12:00Z')
    assert row.window_end == row.valid_time == row.end_time == pd.Timestamp('2026-12-01T12:00Z')
    assert row.accum_hours == 24 and row.precip_total == 0
    assert row.source_published_at == pd.Timestamp('2026-12-01T18:40Z')
    assert row.precip_units == 'in'
    assert six.precip_units.eq('in').all()
    edf = six.loc[six.stid == 'EDFA2']
    assert edf.precip_total.sum() == .1  # Never overwrite the independently reported daily value.
    assert edf.end_time.tolist() == list(pd.date_range('2026-11-30T18:00Z', periods=4, freq='6h'))
    assert six.window_hours.eq(6).all()
    missing = six.loc[(six.stid == 'SHLA2') & (six.source_column == '06-12Z QPE')].iloc[0]
    assert pd.isna(missing.precip_total) and missing.source_value == '' and missing.value_status == 'missing'
    assert edf.verification_eligible.tolist() == [True, True, False, True]
    assert pd.isna(edf.verification_precip_total.iloc[2])
    assert row.verification_eligible and row.verification_precip_total == 0


@pytest.mark.parametrize('daily,values,eligible,status', [
    ('0.00', ['0.00','0.00','0.10','0.00'], [True,True,False,True], 'daily_zero_conflict'),
    ('0.00', ['0.01','0.00','0.00',''], [False,True,True,False], 'daily_zero_conflict'),
    ('0.40', ['0.10']*4, [True]*4, 'consistent'),
    ('0.42', ['0.10']*4, [True]*4, 'consistent'),
    ('0.425', ['0.10']*4, [True]*4, 'consistent'),
    ('0.43', ['0.10']*4, [False]*4, 'complete_mismatch'),
    ('0.10', ['0.10']*4, [False]*4, 'complete_mismatch'),
    ('0.20', ['0.00']*4, [False]*4, 'complete_mismatch'),
    ('0.40', ['0.10','0.10','','0.10'], [True,True,False,True], 'incomplete'),
    ('0.20', ['0.10','0.10','','0.10'], [False]*4, 'partial_exceeds_daily'),
    ('0.28', ['0.10','0.10','','0.10'], [True,True,False,True], 'incomplete'),
    ('0.00', ['']*4, [False]*4, 'incomplete'),
    ('', ['0.10','0.10','-999',''], [True,True,False,False], 'missing_daily_reference'),
])
def test_six_hour_consistency_policy_preserves_source(daily, values, eligible, status):
    raw = ('\n'.join(CSV.decode().splitlines()[:4])+'\nTEST,'+','.join([daily,*values])+'\n').encode()
    outputs = parse_precip(raw, '2026-12-01', NOW, 'source')
    six = outputs['precip6hr']
    day = outputs['precip24hr'].iloc[0]
    assert six.source_value.tolist() == values
    assert day.source_value == daily
    assert six.verification_eligible.tolist() == eligible
    assert six.precip_consistency_status.eq(status).all()
    assert six.consistency_tolerance.eq(.025).all()
    assert six.six_hour_valid_count.eq(sum(v not in ('', '-999') for v in values)).all()
    for row in six.itertuples():
        if row.verification_eligible:
            assert row.verification_precip_total == row.precip_total
        else:
            assert pd.isna(row.verification_precip_total)
    if daily:
        assert day.verification_eligible and day.verification_precip_total == float(daily)
    else:
        assert not day.verification_eligible and pd.isna(day.verification_precip_total)


@pytest.mark.parametrize('value', ['T', '-999', 'nan', 'inf'])
def test_unconfirmed_value_codes_are_preserved_without_becoming_zero(value):
    raw = CSV.replace(b'EDFA2,0.00', f'EDFA2,{value}'.encode())
    row = parse_precip(raw, '2026-12-01', NOW, 'url')['precip24hr'].iloc[0]
    assert row.source_value == value and pd.isna(row.precip_total)
    assert row.value_status != 'reported'


@pytest.mark.parametrize('raw,date', [
    (CSV, '2026-12-02'),
    (CSV.replace(b'24-Hr QPE from', b'wrong header'), '2026-12-01'),
    (CSV.replace(b'20261130 12z', b'20261129 12z'), '2026-12-01'),
    (CSV.replace(b'SHLA2', b'EDFA2'), '2026-12-01'),
    (b'<html>temporarily unavailable</html>', '2026-12-01'),
    (CSV.replace(b'06-12Z QPE', b'changed'), '2026-12-01'),
])
def test_invalid_responses_do_not_parse_as_observations(raw, date):
    with pytest.raises(ValueError): parse_precip(raw, date, NOW, 'url')


@pytest.mark.parametrize('memory', [False, True])
def test_month_partitioning_repeat_runs_and_removed_gauges(tmp_path, memory):
    root = 'memory://aprfc-test-revisions' if memory else str(tmp_path)
    archive = Archive(root)
    archive_precipitation(archive, '2026-12-01', get=get, now=NOW)
    archive_precipitation(archive, '2026-12-01', get=get, now=NOW)
    def read(relative):
        with archive.fs.open(archive.path(relative), 'rb') as f: return pd.read_parquet(f)
    assert len(read('precip6hr/2026_11_archive.parquet')) == 2
    assert len(read('precip6hr/2026_12_archive.parquet')) == 6
    assert len(read('precip24hr/2026_12_archive.parquet')) == 2
    replacement = CSV.split(b'SHLA2')[0].replace(b'EDFA2,0.00', b'EDFA2,0.55')
    archive_precipitation(archive, '2026-12-01', get=lambda *a, **k: Response(replacement), now=NOW)
    assert len(read('precip6hr/2026_11_archive.parquet')) == 1
    assert len(read('precip6hr/2026_12_archive.parquet')) == 3
    frame = read('precip24hr/2026_12_archive.parquet')
    assert len(frame) == 1 and frame.precip_total.iloc[0] == .55
    assert frame.precip_units.eq('in').all()
    assert frame.verification_eligible.all()  # A daily value survives a 6h disagreement.
    assert not read('precip6hr/2026_12_archive.parquet').verification_eligible.any()
    assert not frame.duplicated(['stid','window_start','window_end']).any()
    raw_paths = archive.fs.glob(archive.path('raw/precip/20261201/*.csv'))
    assert len(raw_paths) == 2  # Both source revisions survive.


def test_bad_csv_does_not_replace_existing_month(tmp_path):
    archive = Archive(tmp_path)
    archive_precipitation(archive, '2026-12-01', get=get, now=NOW)
    path = tmp_path/'precip24hr/2026_12_archive.parquet'
    before = path.read_bytes()
    with pytest.raises(ValueError):
        archive_precipitation(archive, '2026-12-01', get=lambda *a, **k: Response(b'<html>error</html>'), now=NOW)
    assert path.read_bytes() == before


def test_current_status_feed_and_snapshots_preserve_recovery_and_empty_lists(tmp_path):
    assert status_feed_url(HTML.decode()) == FEED
    archive = Archive(tmp_path)
    frame = archive_status(archive, get=get, now=NOW)
    assert frame.station_id.tolist() == ['AGKA2','SHLA2','QPF123']
    assert frame.status.tolist() == ['bad','operational','questionable']
    assert frame.is_pseudopoint.tolist() == [False,False,True]
    assert frame.snapshot_time.eq(NOW).all()
    assert frame.status_as_of_source.iloc[0] == '2026-11-15T09:00:00.000Z'
    assert frame.gauge_type.iloc[0] == 'Unheated Tipping'
    empty = lambda url, **kw: Response(HTML if url == STATUS_URL else b'[]')
    archive_status(archive, get=empty, now=NOW+pd.Timedelta(days=1))
    snapshots = sorted((tmp_path/'status/2026_12').glob('*.parquet'))
    assert len(snapshots) == 2
    assert len(pd.read_parquet(snapshots[0])) == 3 and pd.read_parquet(snapshots[1]).empty
    assert list((tmp_path/'raw/status/20261202').glob('*.html'))
    assert list((tmp_path/'raw/status/20261202').glob('*.json'))


def test_changed_status_feed_fails_instead_of_inventing_good_gauges():
    with pytest.raises(ValueError): status_feed_url('<html>unavailable</html>')
    with pytest.raises(ValueError): parse_status(b'{}', NOW, FEED)
    with pytest.raises(ValueError): parse_status(b'[{"Status":"Bad"}]', NOW, FEED)


def test_half_open_endpoint_range():
    assert list(endpoint_dates('202611300000', '202612020000')) == [
        pd.Timestamp('2026-11-30T12:00Z'), pd.Timestamp('2026-12-01T12:00Z')]
    assert list(endpoint_dates('2026-12-01T12:00Z', '2026-12-02T12:00Z')) == [pd.Timestamp('2026-12-01T12:00Z')]
    with pytest.raises(ValueError): endpoint_dates('2026-12-02', '2026-12-01')


def test_cli_precip_failure_still_snapshots_status(tmp_path, monkeypatch):
    import run_aprfc_archiver as runner
    calls = []
    def fail(*a, **k): raise OSError('404 missing source')
    monkeypatch.setattr(runner, 'archive_precipitation', fail)
    monkeypatch.setattr(runner, 'archive_status', lambda *a, **k: calls.append('status'))
    assert main(['--archive-root', 'memory://cli-aprfc', '--date', '2026-12-01']) == 1
    assert calls == ['status']
    with pytest.raises(SystemExit): main(['--status-only', '--date', '2026-12-01'])
