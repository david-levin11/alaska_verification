"""Exercise the real daily runner and Parquet writer without live NOAA requests."""
import tempfile
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pytest
import requests

import archiver_config as config
import nbm_recovery
import run_model_archiver as runner
import utils
from model_archiver import ModelArchiver


@pytest.fixture
def isolated(monkeypatch, tmp_path):
    delays = []
    monkeypatch.setattr(nbm_recovery, "time", SimpleNamespace(sleep=delays.append))
    monkeypatch.setattr(config, "configure_region", lambda region: None)
    monkeypatch.setattr(config, "MODEL_DIR", str(tmp_path))
    monkeypatch.setattr(config, "OBS", str(tmp_path))
    monkeypatch.setattr(config, "REGION", "alaska")
    monkeypatch.setattr(config, "TMP", str(tmp_path / "cache"))
    Path(config.TMP).mkdir()
    monkeypatch.setattr(tempfile, "tempdir", config.TMP)
    for attr in ("MODEL", "ELEMENT", "USE_CLOUD_STORAGE"):
        monkeypatch.setattr(config, attr, getattr(config, attr))
    monkeypatch.setattr(ModelArchiver, "ensure_model_metadata",
                        lambda self: pd.DataFrame({"stid": ["PAJN", "PAFA"]}))
    monkeypatch.setattr(utils.requests, "head", lambda *a, **kw: pytest.fail("unexpected HEAD"))
    return delays


def records(urls):
    return pd.DataFrame([
        dict(station_id=s, init_time=t, forecast_hour=h, valid_time=t+pd.Timedelta(hours=h),
             snow_p50=2.0)
        for t, h in map(nbm_recovery.lead_key, urls) for s in ("PAJN", "PAFA")
    ])


@pytest.mark.parametrize("failures", [0, 1, 3, 4])
def test_07z_f089(failures, isolated, monkeypatch, tmp_path, capsys):
    calls = []
    def extract(self, urls):
        calls.append(list(urls))
        if len(calls) <= failures:
            urls = [u for u in urls if '/07/' not in u or '.f089.' not in u]
        return records(urls)
    monkeypatch.setattr(ModelArchiver, "_extract", extract)
    start = pd.Timestamp("2026-12-21 01:00")
    def run():
        runner.run_monthly_archiving(start, start + pd.Timedelta(hours=18), "nbm", "snow24hr", True)
    if failures == 4:
        with pytest.raises(RuntimeError, match="1 unresolved"):
            run()
    else:
        run()
    assert len(calls[0]) == 68
    assert isolated == [2, 4, 8][:failures]
    for batch in calls[1:]:
        assert list(map(nbm_recovery.lead_key, batch)) == [(pd.Timestamp("2026-12-21 07:00"), 89)]
    path = tmp_path / "nbm/snow24hr/2026_12_archive.parquet"
    data = pd.read_parquet(path)
    assert len(data) == (134 if failures == 4 else 136)
    assert not data.duplicated(["station_id", "init_time", "forecast_hour"]).any()
    if failures == 4:
        assert "2026-12-21 07Z F089" in capsys.readouterr().out
        run()
        assert len(pd.read_parquet(path)) == 136


def test_bad_time_and_partial_station_group(isolated):
    urls = [f"https://example.org/blend.20261221/06/qmd/blend.t06z.qmd.f{h:03}.ak.grib2"
            for h in (24, 48, 72)]
    def get(batch):
        df = records(batch)
        if not isolated:
            df.loc[0, "valid_time"] += pd.Timedelta(hours=1)
            return df.drop(index=3)
        assert batch == urls[:2]
        return df
    df, missing = nbm_recovery.recover_leads(urls, get, "nbmqmd", "maxt", {"PAJN", "PAFA"})
    assert missing == 0 and len(df) == 6 and isolated == [2]


def test_index_timeout_does_not_abort_other_leads(isolated, monkeypatch, tmp_path):
    config.MODEL = "nbm"
    arch = ModelArchiver(config, wxelement="maxt")
    start = pd.Timestamp("2026-12-21 06:00")
    urls = arch.fetch_file_list(start, start)[:2]
    requests_seen = []
    def get(url, **kwargs):
        requests_seen.append(url)
        if ".f024." in url:
            raise requests.Timeout()
        return SimpleNamespace(ok=False, status_code=404, reason="Not Found", close=lambda: None)
    monkeypatch.setattr(utils.requests, "get", get)
    assert arch.process_files(urls).empty
    assert arch.unresolved_leads == 2
    assert isolated == [2, 4, 8]
    assert all(requests_seen.count(u+".idx") == 4 for u in urls)


def test_write_failure_is_fatal(isolated, monkeypatch):
    monkeypatch.setattr(ModelArchiver, "_extract", lambda self, urls: records(urls))
    def fail(*args, **kw):
        raise OSError("disk full")
    monkeypatch.setattr(pd.DataFrame, "to_parquet", fail)
    start = pd.Timestamp("2026-12-21 07:00")
    with pytest.raises(OSError, match="disk full"):
        runner.run_monthly_archiving(start, start, "nbm", "snow24hr", True)


def test_partial_s3_write_then_nonzero(isolated, monkeypatch):
    writes = []
    def extract(self, urls):
        return records([u for u in urls if '.f024.' not in u])
    monkeypatch.setattr(ModelArchiver, "_extract", extract)
    monkeypatch.setattr(ModelArchiver, "write_to_s3",
                        lambda self, df, path, **kw: writes.append(df))
    start = pd.Timestamp("2026-12-21 06:00")
    with pytest.raises(RuntimeError, match="1 unresolved"):
        runner.run_monthly_archiving(start, start, "nbmqmd", "maxt", False)
    assert len(writes) == 1
    assert set(writes[0].forecast_hour) == {48, 72, 96, 120, 144, 168}
