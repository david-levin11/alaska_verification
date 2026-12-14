"""Cache correctness, invalidation, and parity with observation station discovery."""
import ast
import json
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pandas as pd
import pytest
import requests

from grid_utils import grid_coordinates
import urma_grid_cache as cache

ROOT = Path(__file__).parents[1]


def stations(latitudes=(60.,60.5),longitudes=(-150.,-149.5)):
    return pd.DataFrame(dict(stid=['A','B'],latitude=latitudes,longitude=longitudes))


def test_tree_preserves_legacy_nearest_cell_metric_and_ties(tmp_path):
    lat,lon,digest = grid_coordinates([[60,60,60],[61,61,61]], [[210,211,212],[210,211,212]])
    selected = stations((60.5,60.25),(-149.5,-148.1))
    indices = cache.station_indices(lat,lon,digest,selected,tmp_path)
    expected = [np.maximum(np.abs(lat-row.latitude),np.abs(lon-row.longitude)).argmin()
                for row in selected.itertuples()]
    assert indices.tolist() == expected


def test_reuses_cache_after_process_restart_and_station_reordering(tmp_path,monkeypatch):
    lat,lon,digest = grid_coordinates([[60,60,60],[61,61,61]], [[-150,-149,-148],[-150,-149,-148]])
    original = cache.station_indices(lat,lon,digest,stations(),tmp_path)
    cache._MEMORY.clear()
    monkeypatch.setattr(cache,'cKDTree',lambda *a,**k:pytest.fail('unexpected grid search'))
    reused = cache.station_indices(lat,lon,digest,stations().iloc[::-1],tmp_path)
    assert reused.tolist() == original[::-1].tolist()


def test_changed_coordinates_and_grid_invalidate_only_applicable_entries(tmp_path,monkeypatch):
    lat,lon,digest = grid_coordinates([[60,60],[61,61]],[[-150,-149],[-150,-149]])
    built = []
    tree = cache.cKDTree
    monkeypatch.setattr(cache,'cKDTree',lambda *a,**k:(built.append(True),tree(*a,**k))[1])
    first = cache.station_indices(lat,lon,digest,stations((60.,61.),(-150.,-149.)),tmp_path)
    moved = cache.station_indices(lat,lon,digest,stations((61.,61.),(-150.,-149.)),tmp_path)
    assert first.tolist() == [0,3] and moved.tolist() == [2,3]
    assert len(built) == 2
    new_lat,new_lon,new_digest = grid_coordinates(lat+5,lon)
    cache.station_indices(new_lat,new_lon,new_digest,stations(),tmp_path)
    assert len(built) == 3
    assert len(list(tmp_path.glob('*.json'))) == 2


def test_corrupt_cache_is_rebuilt(tmp_path):
    lat,lon,digest = grid_coordinates([[60.]],[[-150.]])
    path = tmp_path/f'{cache.POLICY}-{digest.hex()}.json'
    path.write_text('broken')
    assert cache.station_indices(lat,lon,digest,stations().iloc[:1],tmp_path).tolist() == [0]
    assert json.loads(path.read_text())['grid'] == digest.hex()


def function(path, name, namespace, class_name=None):
    tree = ast.parse((ROOT/path).read_text())
    body = tree.body
    if class_name:
        body = next(n for n in body if isinstance(n,ast.ClassDef) and n.name==class_name).body
    node = next(n for n in body if isinstance(n,ast.FunctionDef) and n.name==name)
    exec(compile(ast.Module(body=[node],type_ignores=[]),path,'exec'),namespace)
    return namespace[name]


def test_urma_inventory_matches_observations_including_inactive_and_dateline_sites(tmp_path,monkeypatch):
    inventory = [
        dict(STID='AJK',LATITUDE=58.,LONGITUDE=-135.,STATUS='INACTIVE'),
        dict(STID='NDBCRIXA2',LATITUDE=58.177,LONGITUDE=-135.052,STATE=None),
        dict(STID='WEST',LATITUDE=52.,LONGITUDE=173.),
        dict(STID='FAR',LATITUDE=64.,LONGITUDE=28.),
        dict(STID='INVALID',LATITUDE='bad',LONGITUDE=-150.),
    ]
    calls = []
    def get(url, params, timeout):
        calls.append(params)
        return SimpleNamespace(raise_for_status=lambda:None,json=lambda:dict(
            SUMMARY={'RESPONSE_CODE':1},STATION=inventory))
    monkeypatch.setattr(requests,'get',get)
    # A stale active-only CSV must not supply the URMA extraction inventory.
    (tmp_path/'alaska_all_active_synoptic_station_metadata.csv').write_text('stid,latitude,longitude\nWRONG,20,20\n')
    cfg = SimpleNamespace(MODEL='urma',REGION='alaska',API_KEY='test',STATE='ak',HFMETAR='0',
                          METADATA_URL='https://example.test',OBS=str(tmp_path))
    ns = dict(pd=pd,Path=Path)
    function('utils.py','parse_metadata',ns)
    ensure = function('model_archiver.py','ensure_model_metadata',ns,'ModelArchiver')
    model = ensure(SimpleNamespace(config=cfg,_print_station_metadata_summary=lambda df:None))
    obs = function('obs_archiver.py','get_station_metadata',dict(requests=requests),'ObsArchiver')
    observed = obs(SimpleNamespace(state='ak',hfmetar='0',api_token='test',metadata_url=cfg.METADATA_URL))
    assert set(model.stid) == set(observed) == {'AJK','NDBCRIXA2','WEST'}
    assert model.latitude.dtype.kind == model.longitude.dtype.kind == 'f'
    assert len(calls) == 4
    assert all('state' not in p and 'status' not in p and 'network' not in p for p in calls)
    assert {p['bbox'] for p in calls} == {'-179.999999,50,-129,73','170,50,179.999999,73'}
