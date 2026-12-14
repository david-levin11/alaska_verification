"""Hawaii URMA index, routing, decoded Mercator points and derived archives."""
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pandas as pd
import pytest

import archiver_config as config
from test_precip_subset_selection import downloader
from test_daily_refs_elements import run_wrapper

ROOT = Path(__file__).parents[1]
URL = 'https://noaa-urma-pds.s3.amazonaws.com/hiurma.20261201/hiurma.t06z.2dvaranl_ndfd.grb2'


@pytest.fixture(autouse=True)
def restore_region():
    config.configure_region('hawaii')
    yield
    config.configure_region('alaska')


@pytest.mark.parametrize('element,ranges', [
    ('Wind',['bytes=867955-976471','bytes=976472-1084988','bytes=1084989-1193505']),
    ('Gust',['bytes=1084989-1193505']),
    ('temp2m',['bytes=289258-397774']),
    ('dewpoint2m',['bytes=397775-515319']),
    ('rh',['bytes=289258-397774','bytes=397775-515319']),
])
def test_supplied_hawaii_index_selects_correct_messages(tmp_path,element,ranges):
    download, actual = downloader((ROOT/'tests/fixtures/hiurma_surface.idx').read_text())
    assert download(URL,str(tmp_path/'subset.grb2'),
        config.HERBIE_XARRAY_STRINGS[element]['urma'],'urma',element)
    assert actual == ranges


def test_hourly_hawaii_urls_for_all_elements(monkeypatch):
    import utils
    monkeypatch.setattr(utils.requests,'head',lambda *a,**kw:SimpleNamespace(ok=True))
    for element in ('Wind','Gust','temp2m','dewpoint2m','rh'):
        urls = utils.get_model_file_list('2026-12-01T06:00','2026-12-01T08:00',
            config.HERBIE_FORECASTS['urma'][element],config.HERBIE_CYCLES['urma'],
            config.MODEL_URLS['urma'],element,'urma',config.HERBIE_DOMAIN)
        assert urls == [URL.replace('t06z',f't{hour:02d}z') for hour in (6,7,8)]


def fields(element):
    lats = np.array([[21.3,21.3],[21.325,21.325]])
    lons = np.array([[202.075,202.1],[202.075,202.1]])
    def field(name,level,units,values,number,category):
        return SimpleNamespace(shortName=name,level=level,typeOfLevel='heightAboveGround',
            units=units,values=np.array(values,dtype=float).reshape(2,2),
            validDate=pd.Timestamp('2026-12-01T06:00'),analDate=pd.Timestamp('2026-12-01T06:00'),
            parameterNumber=number,parameterCategory=category,latlons=lambda:(lats,lons))
    options = dict(
        temperature=field('2t',2,'K',[293.15,294.15,295.15,296.15],0,0),
        dewpoint=field('2d',2,'K',[283.15,284.15,285.15,286.15],6,0),
        speed=field('10si',10,'m s**-1',[5,6,7,8],1,2),
        direction=field('10wdir',10,'Degree true',[90,180,270,0],0,2),
        gust=field('gust',10,'m s**-1',[7,8,9,10],22,2))
    keys = {'Wind':['direction','speed','gust'],'Gust':['gust'],
            'temp2m':['temperature'],'dewpoint2m':['dewpoint'],'rh':['temperature','dewpoint']}
    return [options[k] for k in keys[element]]


@pytest.mark.parametrize('element,column,expected',[
    ('Wind','wind_gust_kt',13.61),('Gust','wind_gust_kt',13.61),
    ('temp2m','temp_2m_f',68.),('dewpoint2m','dewpoint_2m_f',50.),('rh','rh',52.51)])
def test_hawaii_extraction_wraps_longitudes_and_excludes_remote_sites(tmp_path,monkeypatch,element,column,expected):
    import utils
    monkeypatch.setattr(config,'OBS',str(tmp_path/'hawaii/obs'))
    class Messages:
        def __enter__(self): return self
        def __exit__(self,*a): pass
        def __iter__(self): return iter(fields(element))
    monkeypatch.setattr(utils.pygrib,'open',lambda *a:Messages())
    calls = []
    def download(url,path,search_strings,**kwargs):
        calls.append((url,search_strings))
        return path
    monkeypatch.setattr(utils,'download_subset',download)
    stations = pd.DataFrame(dict(stid=['PHNL','REMOTE'],latitude=[21.3,28.],longitude=[-157.925,-177.]))
    result = utils.extract_model_subset_parallel([URL],stations,
        config.HERBIE_XARRAY_STRINGS[element]['urma'],element,'urma',config)
    assert result.station_id.tolist() == ['PHNL']
    assert result[column].iloc[0] == pytest.approx(expected,abs=.01)
    assert result.forecast_hour.eq(0).all() and result.init_time.eq(result.valid_time).all()
    assert calls[0][0] == URL
    assert len(list((tmp_path/'hawaii/obs/urma_grid_indices').glob('*.json'))) == 1


def test_hawaii_extrema_cli_routes_to_regional_root(tmp_path,monkeypatch):
    import run_urma_extrema
    root = tmp_path/'hawaii/model'
    times = pd.date_range('2026-11-30T12:00','2026-12-01T17:00',freq='h')
    data = pd.DataFrame(dict(station_id='PHNL',valid_time=times,temp_2m_f=np.arange(len(times))+60.))
    folder = root/'urma/temp2m'
    folder.mkdir(parents=True)
    for month,frame in data.groupby(data.valid_time.dt.strftime('%Y_%m')):
        frame.to_parquet(folder/f'{month}_archive.parquet',index=False)
    monkeypatch.setattr(config,'HOME',str(tmp_path))
    monkeypatch.setattr('sys.argv',['run_urma_extrema.py','--region','hawaii','--local',
        '--start','2026-12-01','--end','2026-12-01T23:00'])
    run_urma_extrema.main()
    maximum = pd.read_parquet(root/'urma/maxt/2026_12_archive.parquet')
    minimum = pd.read_parquet(root/'urma/mint/2026_12_archive.parquet')
    assert maximum.maxt.tolist() == [77.]
    assert minimum['mint'].tolist() == [72.]
    assert maximum.coverage_ok.all() and minimum.coverage_ok.all()
    assert not (tmp_path/'model/urma/maxt').exists()


def test_daily_hawaii_urma_jobs_and_two_day_extrema(tmp_path):
    result, records, _, _ = run_wrapper(tmp_path,REGION='hawaii',MODELS='urma',RUN_REFS='0',
        REFS_ELEMENTS='Wind rh temp2m',NDFD_ELEMENTS='Wind',OBS_ELEMENTS='Wind')
    assert result.returncode == 0,result.stderr
    model_jobs = [r for r in records if r[0]=='run_model_archiver.py']
    assert [r[r.index('--element')+1] for r in model_jobs] == ['Wind','Gust','temp2m','dewpoint2m','rh']
    extrema = next(r for r in records if r[0]=='run_urma_extrema.py')
    assert extrema[extrema.index('--start')+1] == '202610110000'
    assert extrema[extrema.index('--end')+1] == '202610130000'
    for command in [*model_jobs,extrema]:
        assert command[command.index('--region')+1] == 'hawaii' and '--local' in command
