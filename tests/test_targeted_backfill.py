"""Use real Parquet reads, schedules, recovery and REFS calculations with offline GRIB fixtures."""
from types import SimpleNamespace

import pandas as pd
import pytest

import archiver_config as cfg
import backfill as bf
import nbm_recovery
import run_refs_processing as refs
import utils
from model_archiver import ModelArchiver


@pytest.fixture
def archive(tmp_path, monkeypatch):
    root = tmp_path / "model"
    monkeypatch.setenv("LOG_DIR", str(tmp_path / "logs"))
    monkeypatch.setattr(cfg, "HOME", str(tmp_path))
    monkeypatch.setattr(cfg, "MODEL", cfg.MODEL)
    monkeypatch.setattr(cfg, "ELEMENT", cfg.ELEMENT)
    monkeypatch.setattr(ModelArchiver, "ensure_model_metadata",
                        lambda self: pd.DataFrame({"stid":["PAJN","PANC"]}))
    monkeypatch.setattr(utils.requests, "head", lambda *a, **k: pytest.fail("unexpected HEAD"))
    monkeypatch.setattr(utils.requests, "get", lambda *a, **k: pytest.fail("unexpected GET"))
    for module in (nbm_recovery, refs):
        monkeypatch.setattr(module, "time", SimpleNamespace(sleep=lambda n: None))
    yield root
    monkeypatch.undo()
    cfg.configure_region("alaska")


def fake(urls, field, model):
    rows = []
    for url in urls:
        init, h = nbm_recovery.lead_key(url)
        for station in ("PAJN", "PANC"):
            rows.append(dict(station_id=station, init_time=init, valid_time=init+pd.Timedelta(hours=h),
                             forecast_hour=h, **{k: float(h) for k in bf.fields(model,field)}))
    return pd.DataFrame(rows)


@pytest.mark.parametrize("model,field,cycle,count", [
    ("nbm","snow24hr",7,17), ("nbmqmd","precip24hr",6,18),
    ("hrrr","temp2m",0,16), ("rrfs","rh",12,28)])
def test_backfill_missing_lead_and_station_only(archive, monkeypatch, model, field, cycle, count):
    args = ["--archive-root", str(archive), "--model", model, "--element", field,
            "--start","2026-12-21","--cycles",str(cycle)]
    calls = []
    def extract(self, urls):
        calls.append(list(urls))
        return fake(urls, field, model)
    monkeypatch.setattr(ModelArchiver, "_extract", extract)
    assert bf.main(args) == 0 and not calls
    assert bf.main(args+["--apply"]) == 0 and len(calls[0]) == count
    path = archive/model/field/"2026_12_archive.parquet"
    old = pd.read_parquet(path)
    col = bf.fields(model,field)[0]
    old.loc[2,col] = 888.
    old.iloc[2:].drop(index=3).to_parquet(path,index=False)
    assert bf.main(args+["--apply"]) == 0
    assert len(calls[1]) == 2
    new = pd.read_parquet(path)
    assert len(new) == count*2 and 888. in new[col].values
    assert bf.main(args+["--apply"]) == 0 and len(calls) == 2


@pytest.mark.parametrize("model", ["hrrr","rrfs","rrfsens"])
@pytest.mark.parametrize("field", ["precip6hr","snow6hr"])
def test_accumulation_retry_and_archived_endpoint(archive, monkeypatch, model, field):
    args = ["--archive-root",str(archive),"--model",model,"--element",field,
            "--start","2026-12-21","--cycles","0","--leads","9","--apply"]
    calls = []
    def extract(self, urls):
        calls.append(list(urls))
        return fake(urls[-1:] if len(calls)==1 else urls,field,model)
    monkeypatch.setattr(ModelArchiver, "_extract", extract)
    assert bf.main(args) == 0
    assert [nbm_recovery.lead_key(u)[1] for u in calls[1]] == [3]
    path = archive/model/field/"2026_12_archive.parquet"
    result = pd.read_parquet(path)
    col = bf.ACCUM[field]+"_6h"
    assert (result.loc[result.forecast_hour==9,col]==6).all()
    if model == "rrfsens":
        assert len(calls)==6 and "/m001/" in calls[1][0]
        result = result[~((result.member_id=="m004") & (result.forecast_hour==3))]
    else:
        result = result[result.forecast_hour==9]
    result.to_parquet(path,index=False)
    before = len(calls)
    assert bf.main(args)==0 and len(calls)==before+1
    assert len(calls[-1])==1 and nbm_recovery.lead_key(calls[-1][0])[1]==3
    if model=="rrfsens":
        assert "/m004/" in calls[-1][0]
    result = pd.read_parquet(path)
    assert (result.loc[result.forecast_hour==9,col]==6).all()


def test_refs_month_boundary_and_member_repair(archive,monkeypatch):
    out = archive.parent/"derived"
    args = ["--archive-root",str(archive),"--output-root",str(out),"--model","refs",
            "--element","precip6hr","--start","2026-12-01","--cycles","0","--leads","9","--apply"]
    calls = []
    def extract(self,urls):
        calls.extend(urls)
        return fake(urls,"precip6hr",self.config.MODEL)
    monkeypatch.setattr(ModelArchiver,"_extract",extract)
    assert bf.main(args)==0
    assert len(calls)==28
    result = out/"precip6hr/2026_12_archive.parquet"
    df = pd.read_parquet(result)
    assert df.complete.all() and (df.n_available==14).all() and (df.p50==6).all()
    assert bf.main(args)==0 and len(calls)==28
    df["complete"]=False
    df.to_parquet(result,index=False)
    path = archive/"rrfsens/precip6hr/2026_11_archive.parquet"
    rows = pd.read_parquet(path)
    rows[~((rows.member_id=="m003") & (rows.forecast_hour==15))].to_parquet(path,index=False)
    assert bf.main(args)==0 and len(calls)==29
    assert "rrfsens.20261130/18/m003/" in calls[-1]
    assert pd.read_parquet(result).complete.all()


def test_refs_horizons():
    t = pd.Timestamp("2026-12-01")
    plan = bf.refs_dependencies({(t,60)}, "wind","alaska")
    assert len(plan["rrfsens"])==5 and len(plan["rrfs"])==1 and "hrrr" not in plan
    assert "hrrr" not in bf.refs_dependencies({(t,9)}, "rh","hawaii")


def test_one_missing_derived_member_retries_only_affected_case(archive,monkeypatch):
    args = ["--archive-root",str(archive),"--output-root",str(archive.parent/"refs"),"--model","refs",
            "--element","rh","--start","2026-12-01","--cycles","0","--leads","6","9","--apply"]
    monkeypatch.setattr(ModelArchiver, "_extract",lambda self,urls:fake(urls,"rh",self.config.MODEL))
    original = refs.assemble_refs
    calls = []
    def assemble(root,element,cycle,valid,**kw):
        rows = original(root,element,cycle,valid,**kw)
        lead = (valid-cycle).total_seconds()/3600
        calls.append(lead)
        if lead==6 and calls.count(6)==1:
            rows.loc[rows.member_id=="m001", "source_available"] = False
        return rows
    monkeypatch.setattr(refs,"assemble_refs",assemble)
    assert bf.main(args)==0
    assert calls==[6,9,6]


def test_exhaustion_keeps_other_members(archive,monkeypatch,capsys):
    def extract(self,urls):
        if '/m002/' in urls[0]:
            return pd.DataFrame()
        return fake(urls,"rh","rrfsens")
    monkeypatch.setattr(ModelArchiver,"_extract",extract)
    args = ["--archive-root",str(archive),"--model","rrfsens","--element","rh",
            "--start","2026-12-01","--cycles","0","--leads","6","--apply"]
    assert bf.main(args)==1
    data = pd.read_parquet(archive/"rrfsens/rh/2026_12_archive.parquet")
    assert set(data.member_id)=={"m001","m003","m004","m005"}
    assert "m002 F006" in capsys.readouterr().out


def test_monthly_progress_and_updates(archive, monkeypatch, capsys):
    monkeypatch.setattr(ModelArchiver, "_extract", lambda self, urls: fake(urls, "maxt", "nbm"))
    args = ["--archive-root", str(archive), "--model", "nbm", "--element", "maxt",
            "--start", "2026-11-30", "--end", "2026-12-01", "--cycles", "6", "--leads", "24", "48"]
    assert bf.main(args) == 0
    assert "4 unique source grids need repair" in capsys.readouterr().out
    args.append("--apply")
    assert bf.main(args) == 0
    out = capsys.readouterr().out
    assert "Processed 1/2 months | 1 remaining" in out and "estimated time left" in out
    assert "Processed 2/2 months | 0 remaining" in out
    assert "extracted 8 | added 8 | updated 0" in out
    path = archive/"nbm/maxt/2026_12_archive.parquet"
    data = pd.read_parquet(path).iloc[:3].copy()
    data.loc[data.index[-1], "maxt"] = float("nan")
    data.to_parquet(path, index=False)
    assert bf.main(args) == 0
    out = capsys.readouterr().out
    assert "existing 3 | added 1 | updated 1 | total 4" in out
    assert "Source grids | recovered 1 | unresolved 0" in out
    assert bf.main(args) == 0
    out = capsys.readouterr().out
    assert "Already complete" in out and "Saved " not in out


def test_validation_reads_persisted_data(archive, monkeypatch, capsys):
    monkeypatch.setattr(ModelArchiver, "_extract", lambda self, urls: fake(urls, "maxt", "nbm"))
    write = bf.write_parquet
    monkeypatch.setattr(bf, "write_parquet",
                        lambda df, path, profile: write(df.assign(maxt=float("nan")), path, profile))
    args = ["--archive-root", str(archive), "--model", "nbm", "--element", "maxt",
            "--start", "2026-12-20", "--cycles", "6", "--leads", "24", "--apply"]
    assert bf.main(args) == 1
    out = capsys.readouterr().out
    assert "Post-write validation | 0/1 grids complete" in out
    assert "Source grids | recovered 0 | unresolved 1" in out
