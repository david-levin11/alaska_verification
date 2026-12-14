"""Decode URMA near-surface analyses and derive extrema of hourly samples."""
import numpy as np
import pandas as pd

FIELDS = {
    'temp2m': ({'2t', 't2m'}, 2, 'temp_2m_f'),
    'dewpoint2m': ({'2d', 'd2m'}, 2, 'dewpoint_2m_f'),
    'Gust': ({'gust', 'i10fg', '10fg'}, 10, 'wind_gust_kt'),
}


def decode_wind(messages):
    """Read analyzed 10 m speed/direction/gust, without substituting U/V."""
    specifications = (
        ('wind_speed_kt', 1, {'10si', 'si10', 'ws', 'wind'}, False),
        ('wind_dir_deg', 0, {'10wdir', 'wdir10', 'wdir'}, True),
        ('wind_gust_kt', 22, {'gust', 'i10fg', '10fg'}, False),
    )
    selected, output = [], {}
    for column, number, aliases, direction in specifications:
        found = [m for m in messages if m.typeOfLevel == 'heightAboveGround' and m.level == 10
                 and ((getattr(m, 'parameterCategory', None) == 2 and
                       getattr(m, 'parameterNumber', None) == number) or m.shortName in aliases)]
        if len(found) != 1:
            raise ValueError(f'URMA wind: expected exactly one field for {column}')
        message = found[0]
        units = {'Degree true', 'degree true', 'degrees', 'deg', 'Degree', 'degree'} if direction else {'m s**-1','m s-1','m/s'}
        if message.units not in units:
            raise ValueError(f'URMA {column}: unexpected units {message.units}')
        if pd.Timestamp(message.validDate) != pd.Timestamp(message.analDate):
            raise ValueError('URMA wind requires analysis time equal to valid time')
        if selected and (message.validDate != selected[0].validDate or any(
            not np.array_equal(a,b) for a,b in zip(message.latlons(),selected[0].latlons())
        )):
            raise ValueError('URMA wind fields have different analysis times or grids')
        values = np.ma.asarray(message.values, dtype=float).filled(np.nan)
        values = values if direction else values*1.94384
        output[column] = np.round(np.where(np.isfinite(values),values,np.nan), 0 if direction else 2)
        selected.append(message)
    time = pd.to_datetime(selected[0].validDate, utc=True).tz_convert(None)
    return time, output


def relative_humidity(temperature_k, dewpoint_k):
    """Percent RH relative to liquid water, from unrounded T/Td in kelvin.

    NWS vapor-pressure expression: es(Tc) = 6.112 exp(17.67 Tc/(Tc+243.5)).
    https://www.weather.gov/media/epz/wxcalc/rhTdFromWetBulb.pdf
    """
    t, td = np.asarray(temperature_k, dtype=float)-273.15, np.asarray(dewpoint_k, dtype=float)-273.15
    valid = np.isfinite(t) & np.isfinite(td) & (t > -243.5) & (td > -243.5)
    with np.errstate(invalid='ignore', divide='ignore', over='ignore'):
        rh = 100 * np.exp(17.67*td/(td+243.5) - 17.67*t/(t+243.5))
    return np.where(valid, np.clip(rh, 0, 100), np.nan)


def decode_surface(messages, element):
    """Require exact level, analysis timing, compatible units and one field each."""
    required = ('temp2m', 'dewpoint2m') if element == 'rh' else (element,)
    selected, arrays = {}, {}
    for field in required:
        names, level, _ = FIELDS[field]
        found = [m for m in messages if m.shortName in names and
                 m.typeOfLevel == 'heightAboveGround' and m.level == level]
        if len(found) != 1:
            raise ValueError(f'URMA {field}: expected exactly one {level} m analysis field')
        message = found[0]
        if pd.Timestamp(message.validDate) != pd.Timestamp(message.analDate):
            raise ValueError('URMA requires analysis time equal to valid time')
        expected = {'m s**-1', 'm s-1', 'm/s'} if field == 'Gust' else {'K'}
        if message.units not in expected:
            raise ValueError(f'URMA {field}: unexpected units {message.units}')
        selected[field] = message
        arrays[field] = np.ma.asarray(message.values, dtype=float).filled(np.nan)
    first = selected[required[0]]
    time = pd.Timestamp(first.validDate)
    if time.tzinfo is not None:
        time = time.tz_convert('UTC').tz_localize(None)
    if element == 'rh':
        other = selected['dewpoint2m']
        if pd.Timestamp(other.validDate) != pd.Timestamp(first.validDate):
            raise ValueError('URMA temperature and dewpoint times differ')
        if arrays['temp2m'].shape != arrays['dewpoint2m'].shape or any(
            not np.array_equal(a, b) for a, b in zip(first.latlons(), other.latlons())
        ):
            raise ValueError('URMA temperature and dewpoint grids differ')
        values, column = relative_humidity(arrays['temp2m'], arrays['dewpoint2m']), 'rh'
    else:
        values = arrays[element]
        values = values * 1.94384 if element == 'Gust' else (values-273.15)*1.8+32
        column = FIELDS[element][2]
    values = np.where(np.isfinite(values), values, np.nan)
    return time, np.round(values, 2), column


def temperature_extrema(frame, start, end, *, now=None):
    """Legacy observation windows: MaxT [12Z,06Z), MinT [00Z,18Z).

    Start/end select window endpoints inclusively. Only completed windows are
    considered. Incomplete windows retain sampled extremes for diagnostics but
    their verification value is missing. No interpolation bridges missing hours.
    """
    def utc(value):
        return pd.to_datetime(value, utc=True).tz_convert(None)
    start, end = utc(start), utc(end)
    end = min(end, utc(now if now is not None else pd.Timestamp.now(tz='UTC')))
    columns = ['station_id', 'init_time', 'valid_time', 'forecast_hour', 'date',
               'window_start', 'window_end', 'window_hours', 'sample_count',
               'expected_count', 'coverage_ok', 'sampled_extreme', 'temp_units', 'statistic']
    outputs = {element: [] for element in ('maxt', 'mint')}
    if frame.empty or start > end:
        return {e: pd.DataFrame(columns=columns+[e]) for e in outputs}
    data = frame.copy()
    data['valid_time'] = pd.to_datetime(data.valid_time, utc=True).dt.tz_convert(None)
    data = data.drop_duplicates(['station_id', 'valid_time'], keep='last')
    data['temp_2m_f'] = pd.to_numeric(data.temp_2m_f, errors='coerce')
    data = data.loc[np.isfinite(data.temp_2m_f)]
    data = data.loc[data.valid_time.eq(data.valid_time.dt.floor('h'))]
    for element, offset in (('maxt', 6), ('mint', 18)):
        endpoints = pd.date_range(start.normalize(), end.normalize(), freq='D') + pd.Timedelta(hours=offset)
        for endpoint in endpoints[(endpoints >= start) & (endpoints <= end)]:
            lower = endpoint-pd.Timedelta(hours=18)
            window = data.loc[(data.valid_time >= lower) & (data.valid_time < endpoint)]
            for station, values in window.groupby('station_id', sort=False):
                sampled = values.temp_2m_f.max() if element == 'maxt' else values.temp_2m_f.min()
                count = values.valid_time.nunique()
                complete = count == 18
                outputs[element].append(dict(station_id=station, init_time=endpoint,
                    valid_time=endpoint, forecast_hour=0, date=lower.normalize(),
                    window_start=lower, window_end=endpoint, window_hours=18,
                    sample_count=count, expected_count=18, coverage_ok=complete,
                    sampled_extreme=float(sampled), temp_units='F',
                    statistic='maximum_of_hourly_analyses' if element == 'maxt' else 'minimum_of_hourly_analyses',
                    **{element: float(sampled) if complete else np.nan}))
    return {e: pd.DataFrame(rows, columns=columns+[e]) for e, rows in outputs.items()}
