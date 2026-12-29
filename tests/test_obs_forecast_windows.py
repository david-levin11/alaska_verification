"""Exact native bounds, 12h reference windows, API behavior and safe writes."""
from pathlib import Path
from types import SimpleNamespace
import pandas as pd
import pytest

from obs_forecast_windows import (validate_periods,native_periods,standard_periods,experimental_periods,
    aggregate_windows,fetch_windows,observation_plan)
from experimental_ndfd import install_plan


def period(start,end,stid='A'):
    return dict(station_id=stid,window_start=start,window_end=end)


def station(times,values,**sensors):
    return dict(STID='A',LATITUDE='58',LONGITUDE='-135',ELEVATION='10',
        OBSERVATIONS=dict(date_time=[pd.Timestamp(t).isoformat() for t in times],
            air_temp_set_1=values,**sensors))


@pytest.mark.parametrize('element,hour',[('maxt',0),('mint',12),('minrh',6)])
def test_standard_bounds_endpoints_and_month_boundary(element,hour):
    d=standard_periods(['A'],element,'2026-06-01','2026-06-01 23:59')
    assert len(d)==1
    assert d.window_end.iloc[0]==pd.Timestamp('2026-06-01',tz='UTC')+pd.Timedelta(hours=hour)
    assert (d.window_end-d.window_start).dt.total_seconds().eq(12*3600).all()


def test_native_periods_scan_initialization_month_preserve_partial_and_deduplicate(tmp_path):
    directory=tmp_path/'maxt_native';directory.mkdir()
    d=pd.DataFrame([period('2026-05-31 14:00','2026-06-01 05:00'),
        period('2026-05-31 14:00','2026-06-01 05:00'),
        period('2026-06-01 00:00','2026-06-01 05:00')])
    d.to_parquet(directory/'2026_05_archive.parquet')
    out=native_periods(tmp_path,'maxt','2026-06-01','2026-06-01 23:59')
    assert len(out)==2
    assert set((out.window_end-out.window_start).dt.total_seconds()/3600)=={5,15}
    with pytest.raises(ValueError,match='No mint_native'):
        native_periods(tmp_path,'mint','2026-06-01','2026-06-02')


@pytest.mark.parametrize('element,begin,end,expected',[
    ('maxt','2026-11-09 14:00Z','2026-11-10 05:00Z',16),
    ('mint','2026-11-09 02:00Z','2026-11-09 20:00Z',2),
    ('maxt','2026-11-09 00:00Z','2026-11-09 05:00Z',4),
])
def test_aggregation_exact_bounds_and_end_exclusion(element,begin,end,expected):
    times=pd.date_range('2026-11-09 00:00Z','2026-11-10 06:00Z',freq='h')
    values=list(range(len(times)))
    # A huge endpoint value would change an incorrectly inclusive max/min.
    values[times.get_loc(pd.Timestamp(end))]=1000 if element=='maxt' else -1000
    p=pd.DataFrame([period(begin,end)])
    if element=='maxt' and begin.endswith('14:00Z'):
        expected=28
    d=aggregate_windows([station(times,values)],p,element,{'A':{'cwa':'AJK'}})
    assert d[element].iloc[0]==expected
    assert d.valid_time.iloc[0]==pd.Timestamp(end)
    assert d.last_report.iloc[0]<pd.Timestamp(end)
    assert d.coverage_ok.iloc[0]
    assert d.NWSCWA.iloc[0]=='AJK'


def test_sensor_qc_sparse_periods_and_fallback():
    times=pd.date_range('2026-11-09 00:00Z',periods=13,freq='h')
    source=station(times,[False,float('inf')]+[None]*11,air_temp_set_1d=list(range(13)))
    periods=pd.DataFrame([period('2026-11-09','2026-11-09 12:00')])
    d=aggregate_windows([source],periods,'mint',{})
    assert d.mint.tolist()==[0.]
    assert d.sensor.tolist()==['air_temp_set_1d']
    source['OBSERVATIONS']['air_temp_set_1']=[50]+[None]*12
    d=aggregate_windows([source],periods,'mint',{})
    assert d.mint.tolist()==[50.] and d.n_obs.tolist()==[1]
    assert d.coverage_ok.tolist()==[False]
    assert aggregate_windows([source],periods.assign(station_id='B'),'mint',{}).empty


def test_native_minrh_18h_and_partial_6h():
    times=pd.date_range('2026-11-09 00:00Z','2026-11-10 06:00Z',freq='h')
    source=station(times,[100]*len(times),relative_humidity_set_1=[-1,False]+[65]*(len(times)-2))
    periods=pd.DataFrame([period('2026-11-09 00:00','2026-11-09 06:00'),
        period('2026-11-09 12:00','2026-11-10 06:00')])
    d=aggregate_windows([source],periods,'minrh',{})
    assert d.window_hours.tolist()==[6,18]
    assert d.minrh.tolist()==[65.,65.]
    assert d.n_obs.tolist()==[4,18]


@pytest.fixture
def source(monkeypatch):
    import requests
    calls=[]
    def get(url,params,timeout):
        calls.append(params)
        times=pd.date_range(pd.to_datetime(params['start'],format='%Y%m%d%H%M',utc=True),
            pd.to_datetime(params['end'],format='%Y%m%d%H%M',utc=True),freq='h')
        row=station(times,list(range(len(times))))
        units={'air_temp':'F'}
        if params['vars']=='relative_humidity':
            row['OBSERVATIONS']['relative_humidity_set_1']=list(range(len(times)))
            units={'relative_humidity':'%'}
        return SimpleNamespace(raise_for_status=lambda:None,json=lambda:dict(
            SUMMARY={'RESPONSE_CODE':1},UNITS=units,STATION=[row]))
    monkeypatch.setattr(requests,'get',get)
    archiver=SimpleNamespace(url='https://example.test',api_token='DO_NOT_PRINT',hfmetar='0',
        initial_wait=0,max_retries=2,station_metadata={},_chunk_station_ids=lambda ids:[ids])
    return archiver,calls


def test_fetch_warmup_real_units_and_unchanged_rerun(source,tmp_path):
    archiver,calls=source
    p=standard_periods(['A'],'maxt','2026-06-01','2026-06-01 23:59')
    d=fetch_windows(archiver,p,'maxt')
    assert calls[0]['start']=='202605311200' and calls[0]['end']=='202606010000'
    assert calls[0]['vars']=='air_temp'
    assert d.maxt.tolist()==[11.]
    plan=observation_plan(d,tmp_path,'obs_12hr','maxt')
    assert plan[0][0]==tmp_path/'obs_12hr/maxt/2026_06_archive.parquet'
    manifest=install_plan(plan,{},tmp_path,model='obs_12hr')
    assert manifest.exists()
    assert not observation_plan(d,tmp_path,'obs_12hr','maxt')
    changed=d.assign(maxt=99,tmax=99)
    with pytest.raises(ValueError,match='Changed observations'):
        observation_plan(changed,tmp_path,'obs_12hr','maxt')
    install_plan(observation_plan(changed,tmp_path,'obs_12hr','maxt',replace_conflicts=True),{},tmp_path,model='obs_12hr')
    assert pd.read_parquet(plan[0][0]).maxt.tolist()==[99.]


@pytest.mark.parametrize('payload',[
    {'SUMMARY':{'RESPONSE_CODE':1},'STATION':[],'UNITS':{'air_temp':'C'}},
    {'SUMMARY':{'RESPONSE_CODE':5},'STATION':[]},
])
def test_api_failure_retries_without_exposing_key(source,monkeypatch,capsys,payload):
    import requests
    archiver,_=source
    calls=[]
    def get(*args,**kwargs):
        calls.append(1)
        return SimpleNamespace(raise_for_status=lambda:None,json=lambda:payload)
    monkeypatch.setattr(requests,'get',get)
    p=standard_periods(['A'],'maxt','2026-06-01','2026-06-01 23:59')
    with pytest.raises(RuntimeError,match='no partial batch'):
        fetch_windows(archiver,p,'maxt')
    assert len(calls)==2
    assert 'DO_NOT_PRINT' not in capsys.readouterr().out


def test_real_cli_routes_both_profiles_to_separate_archives(source,tmp_path,monkeypatch):
    import archiver_config as config
    import run_obs_forecast_windows as runner
    from obs_archiver import ObsArchiver
    archiver,calls=source
    monkeypatch.setattr(config,'API_KEY','TEST')
    monkeypatch.setattr(ObsArchiver,'get_station_metadata',lambda self:['A'])
    for key in ['url','api_token','hfmetar','initial_wait','max_retries','station_metadata']:
        monkeypatch.setattr(ObsArchiver,key,getattr(archiver,key),raising=False)
    original=ObsArchiver.__init__
    def init(self,cfg):
        original(self,cfg)
        self.station_metadata={}
        self.initial_wait=0
    monkeypatch.setattr(ObsArchiver,'__init__',init)
    directory=tmp_path/'ndfd_exp/maxt_native';directory.mkdir(parents=True)
    pd.DataFrame([period('2026-05-31 14:00','2026-06-01 05:00')]).to_parquet(directory/'2026_05_archive.parquet')
    common=['--archive-root',str(tmp_path),'--start','2026-06-01','--end','2026-06-01 23:59','--elements','maxt']
    assert runner.main(common)==0
    assert not (tmp_path/'obs_exp').exists()
    # The current metadata inventory may no longer list a historical ID.
    monkeypatch.setattr(ObsArchiver,'get_station_metadata',lambda self:[])
    assert runner.main(common+['--apply'])==0
    assert pd.read_parquet(tmp_path/'obs_exp/maxt/2026_06_archive.parquet').window_hours.tolist()==[15.]
    monkeypatch.setattr(ObsArchiver,'get_station_metadata',lambda self:['A'])
    assert runner.main(common+['--profile','12hr','--apply'])==0
    assert pd.read_parquet(tmp_path/'obs_12hr/maxt/2026_06_archive.parquet').window_hours.tolist()==[12.]


@pytest.mark.parametrize('begin,end',[
    ('2026-11-09','2026-11-09'),('2026-11-10','2026-11-09'),
    ('2026-11-09','2026-11-12'),(None,'2026-11-10'),
])
def test_invalid_periods_are_rejected(begin,end):
    with pytest.raises(ValueError,match='Invalid forecast'):
        validate_periods(pd.DataFrame([period(begin,end)]))


def test_no_data_response_and_all_missing_windows(source,monkeypatch):
    import requests
    archiver,_=source
    monkeypatch.setattr(requests,'get',lambda *a,**k:SimpleNamespace(
        raise_for_status=lambda:None,json=lambda:{'SUMMARY':{'RESPONSE_CODE':2}}))
    p=standard_periods(['A'],'mint','2026-06-01','2026-06-01 23:59')
    assert fetch_windows(archiver,p,'mint').empty
    times=pd.date_range('2026-06-01',periods=12,freq='h',tz='UTC')
    assert aggregate_windows([station(times,[None]*12)],p,'mint',{}).empty


@pytest.mark.parametrize('element,hours,endpoint', [('maxt',15,5),('mint',18,20),('minrh',18,6)])
def test_daily_observations_write_without_any_forecast_archives(source,tmp_path,monkeypatch,element,hours,endpoint):
    import archiver_config as config
    import run_obs_forecast_windows as runner
    from obs_archiver import ObsArchiver
    archiver,calls=source
    monkeypatch.setattr(config,'API_KEY','TEST')
    monkeypatch.setattr(ObsArchiver,'__init__',lambda self,cfg:self.__dict__.update(archiver.__dict__))
    monkeypatch.setattr(ObsArchiver,'get_station_metadata',lambda self:['A'])
    assert runner.main(['--archive-root',str(tmp_path),'--start','2026-06-01',
        '--end','2026-06-01 23:59','--elements',element,'--apply'])==0
    d=pd.read_parquet(tmp_path/f'obs_exp/{element}/2026_06_archive.parquet')
    assert len(d)==1 and d.window_hours.tolist()==[float(hours)]
    assert d.window_end.dt.hour.tolist()==[endpoint]
    assert calls and not (tmp_path/'ndfd_exp').exists()
    assert native_periods(tmp_path,'maxt','2026-06-01','2026-06-02',allow_missing=True).empty


@pytest.mark.parametrize('element,hours,begin,endpoint',[
    ('maxt',15,'2026-05-31 14:00Z','2026-06-01 05:00Z'),
    ('mint',18,'2026-06-01 02:00Z','2026-06-01 20:00Z'),
    ('minrh',18,'2026-05-31 12:00Z','2026-06-01 06:00Z'),
])
def test_regular_experimental_daily_bounds(element,hours,begin,endpoint):
    d=experimental_periods(['A'],element,'2026-06-01','2026-06-01 23:59')
    assert len(d)==1
    assert d.window_start.iloc[0]==pd.Timestamp(begin)
    assert d.window_end.iloc[0]==pd.Timestamp(endpoint)
    assert (d.window_end-d.window_start).dt.total_seconds().iloc[0]==hours*3600


def test_partial_forecast_adds_window_without_duplicate_regular_period(source,tmp_path,monkeypatch):
    import archiver_config as config
    import run_obs_forecast_windows as runner
    from obs_archiver import ObsArchiver
    archiver,_=source
    monkeypatch.setattr(config,'API_KEY','TEST')
    monkeypatch.setattr(ObsArchiver,'__init__',lambda self,cfg:self.__dict__.update(archiver.__dict__))
    monkeypatch.setattr(ObsArchiver,'get_station_metadata',lambda self:['A'])
    directory=tmp_path/'ndfd_exp/maxt_native';directory.mkdir(parents=True)
    pd.DataFrame([period('2026-05-31 14:00','2026-06-01 05:00'),
        period('2026-06-01 00:00','2026-06-01 05:00')]).to_parquet(directory/'2026_05_archive.parquet')
    args=['--archive-root',str(tmp_path),'--start','2026-06-01','--end','2026-06-01 23:59','--elements','maxt','--apply']
    runner.main(args)
    target=tmp_path/'obs_exp/maxt/2026_06_archive.parquet'
    d=pd.read_parquet(target)
    assert len(d)==2 and set(d.window_hours)=={5.,15.}
    assert not d.duplicated(['stid','window_start','window_end']).any()
    before=target.read_bytes()
    runner.main(args)
    assert target.read_bytes()==before


def test_future_observation_windows_skip_without_requests(tmp_path,capsys):
    import run_obs_forecast_windows as runner
    assert runner.main(['--profile','12hr','--archive-root',str(tmp_path),
        '--start','2099-01-01','--end','2099-01-02','--apply'])==0
    assert 'have not ended yet' in capsys.readouterr().out
    assert not list(tmp_path.glob('**/*.parquet'))


@pytest.mark.parametrize('profile,model', [('experimental','obs_exp'), ('12hr','obs_12hr')])
def test_observation_updates_and_retries_do_not_retain_backups(source,tmp_path,monkeypatch,profile,model):
    import json
    import archiver_config as config
    import run_obs_forecast_windows as runner
    from obs_archiver import ObsArchiver
    archiver,_=source
    monkeypatch.setattr(config,'API_KEY','TEST')
    monkeypatch.setattr(ObsArchiver,'__init__',lambda self,cfg:self.__dict__.update(archiver.__dict__))
    monkeypatch.setattr(ObsArchiver,'get_station_metadata',lambda self:['A'])
    args=['--profile',profile,'--archive-root',str(tmp_path),'--start','2026-06-01',
          '--end','2026-06-01 23:59','--elements','maxt','--apply']
    target=tmp_path/model/'maxt/2026_06_archive.parquet'
    manifests=tmp_path/model/'import_manifests'
    assert runner.main(args)==0
    assert len(pd.read_parquet(target))==1
    assert not (tmp_path/model/'import_backups').exists()
    # Extend the endpoint range: an existing monthly file is updated in place.
    args[args.index('--end')+1]='2026-06-02 23:59'
    assert runner.main(args)==0
    assert len(pd.read_parquet(target))==2
    before=target.read_bytes()
    before_manifests=set(manifests.glob('*.json'))
    assert runner.main(args)==0
    assert target.read_bytes()==before
    assert set(manifests.glob('*.json'))==before_manifests
    # Corrected reports still require the existing replacement permission.
    fetch=runner.fetch_windows
    replacement=[99.]
    def revised(*a,**kwargs):
        return fetch(*a,**kwargs).assign(tmax=replacement[0],maxt=replacement[0])
    monkeypatch.setattr(runner,'fetch_windows',revised)
    with pytest.raises(ValueError,match='Changed observations'):
        runner.main(args)
    args+=['--replace-conflicts']
    assert runner.main(args)==0
    data=pd.read_parquet(target)
    assert data.maxt.eq(99).all() and len(data)==2
    assert not data.duplicated(['stid','window_start','window_end']).any()
    assert not (tmp_path/model/'import_backups').exists()
    # Failed validation preserves the active observations and cleans the stage.
    before=target.read_bytes()
    read=pd.read_parquet
    replacement[0]=100.
    def failed_validation(path,*a,**kwargs):
        if Path(path).name.startswith('.ndfd_exp_'):
            raise ValueError('simulated observation stage failure')
        return read(path,*a,**kwargs)
    monkeypatch.setattr(pd,'read_parquet',failed_validation)
    with pytest.raises(ValueError,match='observation stage failure'):
        runner.main(args)
    assert target.read_bytes()==before
    assert not list((tmp_path/model).rglob('.ndfd_exp_*.parquet'))
    statuses=[json.loads(p.read_text())['status'] for p in manifests.glob('*.json')]
    assert statuses.count('installed')==3 and statuses.count('failed')==1
    monkeypatch.setattr(pd,'read_parquet',read)
    assert runner.main(args)==0
    assert pd.read_parquet(target).maxt.eq(100).all()
    assert not (tmp_path/model/'import_backups').exists()
