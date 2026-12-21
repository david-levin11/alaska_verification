"""APRFC runs lagged precipitation and actual-time status independently."""
from test_daily_refs_elements import run_wrapper


def commands(records):
    return [r for r in records if r[0] == 'run_aprfc_archiver.py']


def test_daily_target_is_previous_days_12z_endpoint(tmp_path):
    result, records, _, log = run_wrapper(tmp_path, wrapper_args=['2026-12-20'],
        MODELS='urma', RUN_REFS='0', RUN_APRFC='1', RUN_APRFC_STATUS='1')
    assert result.returncode == 0, result.stderr
    precip, status = commands(records)
    assert '--local' in precip and '--skip-status' in precip
    assert precip[precip.index('--precip-units')+1] == 'in'
    assert precip[precip.index('--date')+1] == '2026-12-20'
    assert '--status-only' in status and '--date' not in status
    assert 'OK: APRFC precipitation' in log and 'OK: APRFC current gauge-status snapshot' in log


def test_explicit_range_and_s3_root_are_forwarded(tmp_path):
    result, records, _, _ = run_wrapper(tmp_path,
        wrapper_args=['--start','202611300000','--end','202612020000'],
        MODELS='urma', RUN_REFS='0', RUN_APRFC='1', RUN_APRFC_STATUS='0',
        SOURCE_STORAGE='s3', APRFC_ARCHIVE_ROOT='s3://test/aprfc', APRFC_PRECIP_UNITS='in')
    assert result.returncode == 0, result.stderr
    command, = commands(records)
    assert '--local' not in command and '--date' not in command
    assert command[command.index('--start')+1] == '202611300000'
    assert command[command.index('--end')+1] == '202612020000'
    assert 's3://test/aprfc' in command and 'in' in command


def test_precip_failure_keeps_status_and_later_jobs(tmp_path):
    result, records, _, log = run_wrapper(tmp_path, MODELS='urma', RUN_REFS='0',
        RUN_APRFC='1', RUN_APRFC_STATUS='1', FAIL_APRFC='1', RUN_OBS_12HR='1')
    assert result.returncode == 1
    assert len(commands(records)) == 2
    assert 'FAILED: APRFC precipitation' in log
    assert 'OK: APRFC current gauge-status snapshot' in log
    assert any(r[0] == 'run_obs_forecast_windows.py' for r in records)


def test_status_failure_reported_independently(tmp_path):
    result, _, _, log = run_wrapper(tmp_path, MODELS='urma', RUN_REFS='0',
        RUN_APRFC='1', RUN_APRFC_STATUS='1', FAIL_APRFC_STATUS='1')
    assert result.returncode == 1
    assert 'OK: APRFC precipitation' in log and 'FAILED: APRFC current gauge-status snapshot' in log


def test_hawaii_and_disabled_do_not_fetch_aprfc(tmp_path):
    for region, sub in [('hawaii','hi'), ('alaska','ak')]:
        folder = tmp_path/sub; folder.mkdir()
        result, records, _, _ = run_wrapper(folder, MODELS='urma', RUN_REFS='0', REGION=region,
            RUN_APRFC='1' if region == 'hawaii' else '0', RUN_APRFC_STATUS='1' if region == 'hawaii' else '0',
            REFS_ELEMENTS='Wind rh precip6hr temp2m')
        assert result.returncode == 0 and not commands(records)


def test_dry_run_does_not_retrieve_sources(tmp_path):
    result, records, _, log = run_wrapper(tmp_path, MODELS='urma', RUN_REFS='0',
        DRY_RUN='1', RUN_APRFC='1', RUN_APRFC_STATUS='1')
    assert result.returncode == 0 and not records
    assert log.count('DRY_RUN: python run_aprfc_archiver.py') == 2


def test_aprfc_defaults_follow_observation_job(tmp_path):
    result, records, _, _ = run_wrapper(tmp_path, MODELS='urma', RUN_REFS='0',
        RUN_OBS='1', RUN_APRFC='', RUN_APRFC_STATUS='')
    assert result.returncode == 0, result.stderr
    assert len(commands(records)) == 2
