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
