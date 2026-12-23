import pandas as pd
import pytest

import archiver_config as config
from nbm_deterministic import source_model
from utils import get_model_file_list


@pytest.mark.parametrize("model", ["nbm", "nbmqmd"])
def test_daily_qmd_cycles_and_extrema(monkeypatch, model):
    monkeypatch.setattr("utils.requests.head", lambda *a, **kw: type("Response", (), {"ok": True}))
    start = pd.Timestamp("2026-11-30")
    assert config.HERBIE_CYCLES["nbm"] == "6h"
    for field, leads in config.HERBIE_FORECASTS[model].items():
        source = source_model(model, field)
        if source != "nbmqmd":
            continue
        urls = get_model_file_list(start, start + pd.Timedelta(hours=23), leads,
                                   config.HERBIE_CYCLES[source], "https://example.org",
                                   field, model=source)
        runs = {url.split("/")[-3] for url in urls}
        assert runs == {"00", "06", "12", "18"}, field
        first = {"maxt": [30, 24, 18, 36], "mint": [18, 36, 30, 24],
                 "minrh": [30, 24, 18, 12]}
        if field in first:
            for run, lead in zip(sorted(runs), first[field]):
                hours = [int(url.split(".f")[-1][:3]) for url in urls if f"/{run}/" in url]
                assert hours == list(range(lead, 175, 24)), (field, run)


@pytest.mark.parametrize("model,field", [
    ("nbm", "precip24hr"), ("nbmqmd", "precip24hr"),
    ("nbm", "snow6hr"), ("nbm", "snow24hr"),
    ("nbm", "snow48hr"), ("nbm", "snow72hr"),
])
def test_accumulation_leads_by_cycle(monkeypatch, model, field):
    monkeypatch.setattr("utils.requests.head", lambda *a, **kw: type("Response", (), {"ok": True}))
    source = source_model(model, field)
    start = pd.Timestamp("2026-12-21") + pd.Timedelta(hours=int(source == "nbm"))
    urls = get_model_file_list(start, start + pd.Timedelta(hours=18),
                               config.HERBIE_FORECASTS[model][field],
                               config.HERBIE_CYCLES[source], "https://example.org",
                               field, model=source)
    for i in range(4):
        hour = start.hour + 6*i
        actual = [int(url.split(".f")[-1][:3]) for url in urls if f"/{hour:02d}/" in url]
        if field == "precip24hr":
            expected = list(range(24, 91, 6)) + list(range(102 if i % 2 else 96, 169, 12))
        elif field == "snow6hr":
            expected = list(range(11, 168, 6))
        else:
            first = {"snow24hr": 29, "snow48hr": 53, "snow72hr": 77}[field]
            expected = list(range(first, 84, 6)) + list(range(89 if i % 2 else 95, 168, 12))
        assert actual == expected, (field, hour)
