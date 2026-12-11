"""Run the real backfill shell with dry-run output and no archive writes."""
from pathlib import Path
import os
import subprocess
import pytest

ROOT = Path(__file__).parents[1]


def run_backfill(tmp_path, *args):
    script = tmp_path/'run_urma_backfill.sh'
    script.write_text((ROOT/script.name).read_text())
    return subprocess.run(['bash',str(script),*args], capture_output=True,text=True,
        env=dict(os.environ,DRY_RUN='1',LOG_DIR=str(tmp_path/'logs')))


def test_monthly_batches_and_first_window_warmup(tmp_path):
    result = run_backfill(tmp_path,'--start','2026-05-01','--end','2026-06-02','--local')
    assert result.returncode == 0, result.stderr
    lines = result.stdout.splitlines()
    assert len(lines) == 12
    assert '2026-04-30\\ 06:00' in lines[0]
    assert '--element Wind' in lines[0] and '--local' in lines[0]
    assert 'run_urma_extrema.py --start 2026-05-01 --end 2026-06-01' in lines[5]
    assert '2026-05-31\\ 06:00' in lines[6]
    assert 'run_urma_extrema.py --start 2026-06-01 --end 2026-06-02' in lines[11]


@pytest.mark.parametrize('start,end',[('2026-05-01','2026-05-01'),('2026-06-01','2026-05-01'),('bad','2026-06-01')])
def test_invalid_dates_do_not_run_jobs(tmp_path,start,end):
    result = run_backfill(tmp_path,'--start',start,'--end',end)
    assert result.returncode == 2
    assert 'DRY_RUN:' not in result.stdout
