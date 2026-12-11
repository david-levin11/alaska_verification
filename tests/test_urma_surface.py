"""URMA index selection, decoded units, humidity, and exact hourly windows."""
from pathlib import Path
from types import SimpleNamespace
import numpy as np
import pandas as pd
import pytest

import archiver_config as config
from urma_surface import decode_surface, decode_wind, relative_humidity, temperature_extrema
from run_urma_extrema import process_range
from test_precip_subset_selection import downloader
from test_temperature import extraction_function


def message(field, values, time='2026-12-10T06:00', **changes):
    values = np.ma.asarray(values, dtype=float).reshape(1, -1)
    item = dict(shortName={'temp2m':'2t', 'dewpoint2m':'2d', 'Gust':'gust'}[field],
        level=10 if field == 'Gust' else 2, typeOfLevel='heightAboveGround',
        units='m s**-1' if field == 'Gust' else 'K', values=values,
        validDate=pd.Timestamp(time), analDate=pd.Timestamp(time),
        latlons=lambda: (np.full(values.shape, 60.), np.arange(values.size).reshape(values.shape)-150.))
    return SimpleNamespace(**(item | changes))


@pytest.mark.parametrize('element,ranges', [
    ('Wind', ['bytes=22322482-25055871', 'bytes=25055872-27789261', 'bytes=27789262-30522651']),
    ('temp2m', ['bytes=7288924-10250081']),
    ('dewpoint2m', ['bytes=10250082-13211239']),
    ('Gust', ['bytes=27789262-30522651']),
    ('rh', ['bytes=7288924-10250081', 'bytes=10250082-13211239']),
])
def test_supplied_index_selects_exact_levels_and_ranges(tmp_path, element, ranges):
    download, actual = downloader((Path(__file__).parent/'fixtures/urma_surface.idx').read_text())
    assert download('https://example.test/akurma.grb2', str(tmp_path/'subset.grb2'),
        config.HERBIE_XARRAY_STRINGS[element]['urma'], 'urma', element)
    assert actual == ranges


@pytest.mark.parametrize('element,column', [('temp2m','temp_2m_f'), ('dewpoint2m','dewpoint_2m_f')])
def test_kelvin_conversion_and_missing(element, column):
    time, values, name = decode_surface([message(element, [273.15, 233.15, np.nan])], element)
    assert time == pd.Timestamp('2026-12-10T06:00')
    assert name == column
    np.testing.assert_allclose(values, [[32., -40., np.nan]], equal_nan=True)


def test_gust_knots_and_rh_from_matching_grid():
    _, gust, name = decode_surface([message('Gust', [0,10])], 'Gust')
    assert name == 'wind_gust_kt'
    np.testing.assert_allclose(gust, [[0, 19.44]])
    _, rh, name = decode_surface([message('temp2m', [293.15, 273.15]),
                                  message('dewpoint2m', [283.15, 273.15])], 'rh')
    assert name == 'rh'
    np.testing.assert_allclose(rh, [[52.51, 100]], atol=.01)
    assert np.isnan(relative_humidity([np.nan], [273.15])[0])
    assert relative_humidity([273.15], [274.15])[0] == 100


def test_masks_and_invalid_metadata_are_not_silently_decoded():
    masked = np.ma.array([[273.15, 300]], mask=[[False, True]])
    assert np.isnan(decode_surface([message('temp2m', masked)], 'temp2m')[1][0,1])
    for changes in ({'units':'C'}, {'level':10}, {'validDate':pd.Timestamp('2026-12-10T07:00')}):
        with pytest.raises(ValueError):
            decode_surface([message('temp2m', [273.15], **changes)], 'temp2m')
    with pytest.raises(ValueError, match='exactly one'):
        decode_surface([], 'Gust')
    with pytest.raises(ValueError, match='times differ'):
        decode_surface([message('temp2m',[273.15]), message('dewpoint2m',[273.15],time='2026-12-10T07:00')], 'rh')
    with pytest.raises(ValueError, match='grids differ'):
        decode_surface([message('temp2m',[273.15]), message('dewpoint2m',[273.15],
            latlons=lambda: (np.array([[61.]]),np.array([[-150.]])))], 'rh')


def test_production_extractor_uses_urma_subset_and_analysis_timestamps(tmp_path, monkeypatch):
    monkeypatch.setattr(config, 'OBS', str(tmp_path))
    ns = extraction_function()
    class Messages:
        def __enter__(self): return self
        def __exit__(self, *args): pass
        def __iter__(self): return iter([message('temp2m',[273.15,233.15])])
        def seek(self,*args): pass
        def message(self,*args): return message('temp2m',[273.15,233.15])
    calls = []
    def download(url, path, strings, **kwargs):
        calls.append((strings, kwargs))
        return path
    ns.update(pygrib=SimpleNamespace(open=lambda *a:Messages()), download_subset=download,
        parse_date_and_time_from_url=lambda *a:('20261210','06'),
        ll_to_index=lambda lat,lon,*a:(0,int(lon+150)))
    stations = pd.DataFrame(dict(stid=['A','B'], latitude=[60]*2, longitude=[-150,-149]))
    result = ns['extract_model_subset_parallel'](['test.grib2'], stations,
        config.HERBIE_XARRAY_STRINGS['temp2m']['urma'], 'temp2m', 'urma', config)
    assert result.temp_2m_f.tolist() == [32.,-40.]
    assert result.forecast_hour.eq(0).all()
    assert result.init_time.eq(result.valid_time).all()
    assert calls[0][1]['require_all_matches']


def wind_messages():
    return [message('Gust', values, shortName=name, units=units,
        parameterCategory=2, parameterNumber=number) for name,units,number,values in (
            ('10wdir','Degree true',0,[90.,180.]),
            ('10si','m s**-1',1,[5.,10.]),
            ('gust','m s**-1',22,[7.,12.]))]


def test_wind_archive_contains_speed_direction_and_gust():
    time, arrays = decode_wind(wind_messages())
    assert time == pd.Timestamp('2026-12-10T06:00')
    assert set(arrays) == {'wind_speed_kt','wind_dir_deg','wind_gust_kt'}
    np.testing.assert_allclose(arrays['wind_speed_kt'],[[9.72,19.44]])
    np.testing.assert_allclose(arrays['wind_gust_kt'],[[13.61,23.33]])
    assert arrays['wind_dir_deg'].tolist() == [[90.,180.]]
    with pytest.raises(ValueError,match='wind_gust_kt'):
        decode_wind(wind_messages()[:-1])


def test_wind_extraction_reuses_temperature_grid_cache(tmp_path, monkeypatch):
    from urma_grid_cache import _MEMORY
    monkeypatch.setattr(config,'OBS',str(tmp_path))
    stations = pd.DataFrame(dict(stid=['A','B'],latitude=[60,60],longitude=[-150,-149]))
    def run(element, fields):
        ns = extraction_function()
        class Messages:
            def __enter__(self): return self
            def __exit__(self,*a): pass
            def __iter__(self): return iter(fields)
        ns.update(pygrib=SimpleNamespace(open=lambda *a:Messages()),
            download_subset=lambda url,path,*a,**kw:path,
            parse_date_and_time_from_url=lambda *a:('20261210','06'))
        return ns['extract_model_subset_parallel'](['test.grib2'],stations,
            config.HERBIE_XARRAY_STRINGS[element]['urma'],element,'urma',config)
    temperature = run('temp2m',[message('temp2m',[273.15,233.15])])
    assert temperature.temp_2m_f.tolist() == [32.,-40.]
    _MEMORY.clear()  # Next element's CLI is a fresh process.
    import urma_grid_cache
    monkeypatch.setattr(urma_grid_cache,'cKDTree',lambda *a,**kw:pytest.fail('rebuilt cached tree'))
    wind = run('Wind',wind_messages())
    assert wind.wind_gust_kt.tolist() == [13.61,23.33]
    assert wind.wind_speed_kt.tolist() == [9.72,19.44]


def temperatures():
    times = pd.date_range('2026-11-30T00:00', '2026-12-01T23:00', freq='h')
    return pd.DataFrame(dict(station_id='A', init_time=times, valid_time=times,
        forecast_hour=0, temp_2m_f=np.arange(len(times),dtype=float)))


def test_extrema_boundaries_month_crossing_and_missing_hours():
    frame = temperatures()
    # Endpoints are excluded: the very high 06Z sample belongs to a later window.
    frame.loc[frame.valid_time.eq(pd.Timestamp('2026-12-01T06:00')), 'temp_2m_f'] = 999
    result = temperature_extrema(frame, '2026-12-01', '2026-12-01T23:00', now='2026-12-02')
    row = result['maxt'].iloc[0]
    assert row.maxt == 29 and row.sample_count == row.expected_count == 18
    assert row.window_start == pd.Timestamp('2026-11-30T12:00')
    assert row.window_end == row.valid_time == pd.Timestamp('2026-12-01T06:00')
    assert row.date == pd.Timestamp('2026-11-30')
    assert result['mint'].iloc[0]['mint'] == 24
    missing = frame.loc[frame.valid_time != pd.Timestamp('2026-12-01T03:00')]
    row = temperature_extrema(missing,'2026-12-01','2026-12-02', now='2026-12-02')['maxt'].iloc[0]
    assert not row.coverage_ok and row.sample_count == 17 and np.isnan(row.maxt)
    assert row.sampled_extreme == 29
    assert temperature_extrema(frame,'2026-12-01','2026-12-02', now='2026-12-01T05:00')['maxt'].empty


def test_parquet_derivation_reads_previous_month_and_is_repeatable(tmp_path):
    frame = temperatures()
    folder = tmp_path/'urma/temp2m'
    folder.mkdir(parents=True)
    for month, data in frame.groupby(frame.valid_time.dt.strftime('%Y_%m')):
        data.to_parquet(folder/f'{month}_archive.parquet', index=False)
    for _ in range(2):
        process_range(tmp_path, '2026-12-01', '2026-12-01T23:00', now='2026-12-02')
    result = pd.read_parquet(tmp_path/'urma/maxt/2026_12_archive.parquet')
    assert len(result) == 1 and result.maxt.iloc[0] == 29
    assert result.coverage_ok.all()


def test_hourly_urma_configuration():
    assert config.HERBIE_CYCLES['urma'] == '1h'
    for element in ('Gust','temp2m','dewpoint2m','rh'):
        assert element in config.AVAILABLE_FIELDS['urma']
        assert config.HERBIE_FORECASTS['urma'][element] == [0]


def test_extrema_s3_layout_and_late_hour_repair():
    import fsspec
    root = 'memory://urma-extrema-tests/urma'
    fs = fsspec.filesystem('memory')
    fs.makedirs('/urma-extrema-tests/urma', exist_ok=True)
    frame = temperatures()
    absent = pd.Timestamp('2026-12-01T03:00')
    for complete in (False, True):
        current = frame if complete else frame.loc[frame.valid_time != absent]
        for month, data in current.groupby(current.valid_time.dt.strftime('%Y_%m')):
            with fs.open(f'/urma-extrema-tests/urma/{month}_urma_temp2m_archive.parquet', 'wb') as output:
                data.to_parquet(output, index=False)
        process_range(root,'2026-12-01','2026-12-01T23:00',local=False,now='2026-12-02')
        with fs.open('/urma-extrema-tests/urma/2026_12_urma_maxt_archive.parquet','rb') as source:
            result = pd.read_parquet(source)
        assert len(result) == 1
        assert bool(result.coverage_ok.iloc[0]) == complete
        assert result.sample_count.iloc[0] == (18 if complete else 17)
        if complete:
            assert result.maxt.iloc[0] == 29


def test_duplicate_hours_keep_last_without_inflating_completeness():
    frame = temperatures()
    replacement = frame.loc[frame.valid_time == pd.Timestamp('2026-12-01T03:00')].assign(temp_2m_f=-99.)
    frame = pd.concat([frame, replacement], ignore_index=True)
    row = temperature_extrema(frame,'2026-12-01','2026-12-01T23:00',now='2026-12-02')['mint'].iloc[0]
    assert row['mint'] == -99 and row.sample_count == 18 and row.coverage_ok
