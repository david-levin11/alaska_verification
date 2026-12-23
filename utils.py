import os
import gc
import sys
import re
import tempfile
import shutil
import pygrib
from grib_timestamps import percentile_times
import numpy as np
import pandas as pd
from ensemble_processing import add_interval_precip_from_total
import requests
from download_retry import get_with_retry
import fsspec
import xarray as xr
from datetime import datetime
from pathlib import Path
from scipy.spatial import cKDTree
from concurrent.futures import ThreadPoolExecutor, as_completed
import archiver_config as config  # Update 'your_module' with actual config import path

station_index_cache = {}

def K_to_F(kelvin):
  fahrenheit = 1.8*(kelvin-273)+32.
  return fahrenheit

def MS_to_KTS(ms):
    return ms*1.94384

def MS_to_MPH(ms):
    return ms*2.23694

def MM_to_IN(mm):
    return mm*0.0393701

def M_to_IN(m):
    return m*39.3701

def build_kdtree(lats, lons):
    """
    Build a cKDTree from 2D lat/lon arrays.
    Returns:
        tree: cKDTree object
        shape: original shape of the lat/lon grids
    """
    latlon_points = np.column_stack((lats.ravel(), lons.ravel()))
    tree = cKDTree(latlon_points)
    return tree, lats.shape

def query_kdtree(tree, shape, station_lat, station_lon):
    """
    Query cKDTree and return 2D grid indices (iy, ix)
    """
    dist, idx = tree.query([station_lat, station_lon])
    iy, ix = np.unravel_index(idx, shape)
    return iy, ix


def normalize_lons_to_minus180_180(lons):
    """Shift lons from [0, 360] to [-180, 180] only if needed."""
    if np.nanmin(lons) >= 0:
        #print("Found test case!")
        lons = ((lons + 180) % 360) - 180
    return lons

# def ll_to_index(loclat, loclon, datalats, datalons):
#     datalons = normalize_lons_to_minus180_180(datalons)

#     abslat = np.abs(datalats - loclat)
#     abslon = np.abs(datalons - loclon)
#     c = np.maximum(abslon, abslat)
#     latlon_idx_flat = np.argmin(c)
#     latlon_idx = np.unravel_index(latlon_idx_flat, datalons.shape)
#     return latlon_idx

def ll_to_index(loclat, loclon, datalats, datalons):
    # Force numeric arrays
    lat_arr = np.asarray(datalats, dtype=float)
    lon_arr = np.asarray(datalons, dtype=float)

    # Force numeric scalars (helpful if they arrive as strings)
    loclat = float(loclat)
    loclon = float(loclon)

    # Put both grids and point lon into the same -180..180 convention
    lon_arr = normalize_lons_to_minus180_180(lon_arr)
    loclon = ((loclon + 180.0) % 360.0) - 180.0

    # Compute simple Chebyshev distance on the grid
    abslat = np.abs(lat_arr - loclat)
    abslon = np.abs(lon_arr - loclon)
    c = np.maximum(abslon, abslat)

    idx_flat = np.argmin(c)
    return np.unravel_index(idx_flat, lon_arr.shape)

def create_wind_metadata(url, token, state, vars, precip=0):
    if precip==0:
        params = {
            "token": token,
            "vars": vars,
            "state": state,
            "output": "json"
        }
    else:
        params = {
            "token": token,
            "precip": precip,
            "state": state,
            "output": "json"
        }
    response = requests.get(url, params=params)
    if response.status_code == 200:
        return response.json()
    else:
        raise Exception(f"Failed to fetch metadata: {response.status_code}")

def create_precip_metadata(url, token, state, networks):
    params = {
        "token": token,
        "precip": "1",
        "network": networks,
        "state": state,
        "output": "json"
    }
    response = requests.get(url, params=params)
    if response.status_code == 200:
        return response.json()
    else:
        raise Exception(f"Failed to fetch metadata: {response.status_code}")

def create_all_station_metadata(
    url,
    token,
    state,
    status="active",
    networks=None,
):
    """
    Fetch metadata for all active Synoptic stations in a state, regardless
    of whether they report a particular weather variable.

    Parameters
    ----------
    url : str
        Synoptic metadata endpoint.
    token : str
        Synoptic API token.
    state : str
        State abbreviation, e.g. "ak".
    status : str
        Station status. Default is "active".
    networks : str or None
        Optional comma-separated Synoptic network list. If None, do not
        restrict by network.

    Returns
    -------
    dict
        Synoptic metadata JSON response.
    """

    params = {
        "token": token,
        "state": state,
        "status": status,
        "output": "json",
    }

    if networks:
        params["network"] = networks

    response = requests.get(url, params=params, timeout=30)

    if response.status_code == 200:
        return response.json()

    raise Exception(
        f"Failed to fetch all-station metadata: "
        f"{response.status_code} {response.text[:500]}"
    )

def parse_metadata(data):
    """
    Parse Synoptic metadata JSON into a station dataframe.

    Keeps the expected stid/name/lat/lon/elevation fields but is tolerant
    of missing optional metadata.
    """

    stations = data.get("STATION", [])

    records = []

    for stn in stations:
        stid = stn.get("STID")
        lat = stn.get("LATITUDE")
        lon = stn.get("LONGITUDE")

        if stid is None or lat is None or lon is None:
            continue

        records.append(
            {
                "stid": str(stid).strip(),
                "name": stn.get("NAME"),
                "latitude": lat,
                "longitude": lon,
                "elevation": stn.get("ELEVATION"),
                "status": stn.get("STATUS"),
                "mnet_id": stn.get("MNET_ID"),
                "network": stn.get("MNET_SHORTNAME"),
                "timezone": stn.get("TIMEZONE"),
            }
        )

    df = pd.DataFrame.from_records(records)

    if df.empty:
        return df

    df["latitude"] = pd.to_numeric(df["latitude"], errors="coerce")
    df["longitude"] = pd.to_numeric(df["longitude"], errors="coerce")
    df["elevation"] = pd.to_numeric(df["elevation"], errors="coerce")

    df = df.dropna(subset=["stid", "latitude", "longitude"])
    df = df.drop_duplicates(subset=["stid"])

    return df

def extract_timestamp(filename):
    time_str = os.path.basename(filename).split("_")[-1]
    return datetime.strptime(time_str, "%Y%m%d%H%M")

def get_ndfd_file_list(start, end, element_dict, element_type):
    start = pd.to_datetime(start, format="%Y%m%d%H%M") - pd.Timedelta(days=3)
    end = pd.to_datetime(end, format="%Y%m%d%H%M")
    date_range = pd.date_range(start=start, end=end, freq="D")

    base_s3 = config.NDFD_S3_BASE
    fs = fsspec.filesystem("s3", anon=True)
    if element_type == "Wind":
        filtered_files = {"wspd": [], "wdir": []}
        components = ["wspd", "wdir"]
    elif element_type == "Gust":
        filtered_files = {"wgust": []}
        components = ["wgust"]
    elif element_type == "precip6hr":
        filtered_files = {"qpf": []}
        components = ["qpf"]
    elif element_type == "maxt":
        filtered_files = {"maxt": []}
        components = ["maxt"]
    elif element_type == "mint":
        filtered_files = {"mint": []}
        components = ["mint"]
    elif element_type == "snow6hr":
        filtered_files = {"snow": []}
        components = ["snow"]
    elif element_type == "rh":
        filtered_files = {"rh": []}
        components = ["rh"]
    elif element_type == "minrh":
        filtered_files = {"minrh": []}
        components = ["minrh"]

    for component in components:
        prefixes = element_dict[element_type][component]
        for tdate in date_range:
            for prefix in prefixes:
                if element_type != "rh":
                    pattern = f"{base_s3}/{component}/{tdate:%Y}/{tdate:%m}/{tdate:%d}/{prefix}_*"
                else:
                    pattern = f"{base_s3}/{component}m/{tdate:%Y}/{tdate:%m}/{tdate:%d}/{prefix}_*"
                try:
                    matched_files = fs.glob(pattern)
                    for file in matched_files:
                        filename = os.path.basename(file)
                        try:
                            ftime = datetime.strptime(filename.split("_")[-1], "%Y%m%d%H%M")
                            if ftime.hour in [11, 23]:
                                filtered_files[component].append(file)
                        except ValueError:
                            continue
                except Exception as e:
                    print(f"⚠️ Could not fetch files for {pattern}: {e}")

    return filtered_files

def process_file_pair(speed_file, dir_file, station_df, tmp_dir, element_keys):
    from grid_utils import grid_coordinates, outside_hawaii_grid
    from ndfd_grib import load_ndfd_dataset, read_ndfd_minrh_windows
    station_index_cache = {}  # This decoded grid only.
    records = []
    try:
        speed_url = f'simplecache::s3://{speed_file}'
        dir_url = f'simplecache::s3://{dir_file}' if dir_file else None

        with fsspec.open(speed_url, s3={"anon": True}, filecache={"cache_storage": tmp_dir}) as f_speed:
            ds_speed = load_ndfd_dataset(f_speed.name, source=speed_file)
            minrh_windows = read_ndfd_minrh_windows(f_speed.name) if config.ELEMENT == 'minrh' else None
        #print(f"Our dataset is: {ds_speed}")
        ds_dir = None
        if dir_url:
            with fsspec.open(dir_url, s3={"anon": True}, filecache={"cache_storage": tmp_dir}) as f_dir:
                ds_dir = load_ndfd_dataset(f_dir.name, source=dir_file)

        lats = ds_speed.latitude.values
        lons = normalize_lons_to_minus180_180(ds_speed.longitude.values)
        lats, lons, grid_id = grid_coordinates(lats, lons)
        steps = pd.to_timedelta(np.atleast_1d(ds_speed.step.values))
        valid_times = pd.to_datetime(np.atleast_1d(ds_speed.valid_time.values))

        spd_key = element_keys[0]
        if minrh_windows is not None:
            # The original messages have already been checked as MinRH.
            # Avoid depending on a version-specific ecCodes shortName.
            fields = list(ds_speed.data_vars)
            if len(fields) != 1:
                raise ValueError(f'Expected one MinRH variable, found {fields}')
            spd_key = fields[0]
            reference = pd.Timestamp(ds_speed.time.values)
            # Match arrays by the decoder's encoded step, not its derived
            # valid_time: a clipped first interval can have the wrong derived
            # endpoint. Never assume GRIB message order equals sorted step order.
            windows_by_step = {pd.Timedelta(hours=w['encoded_forecast_hour']): w for w in minrh_windows}
            if len(windows_by_step) != len(minrh_windows) or set(steps) != set(windows_by_step):
                raise ValueError('Decoded MinRH steps disagree with GRIB messages')
            ordered_windows = [windows_by_step[step] for step in steps]
            if any(w['init_time'] != reference for w in ordered_windows):
                raise ValueError('Decoded MinRH reference disagrees with GRIB messages')
            valid_times = pd.DatetimeIndex([w['window_end'] for w in ordered_windows])
            steps = valid_times-reference
            windows_by_end = {w['window_end']: w for w in ordered_windows}
            if len(windows_by_end) != len(ordered_windows):
                raise ValueError('Duplicate explicit MinRH endpoints')
        speed_array = ds_speed[spd_key].values.reshape((-1,) + lats.shape)
        dir_array = ds_dir[element_keys[1]].values.reshape((-1,) + lats.shape) if ds_dir and len(element_keys) > 1 else None

        for _, row in station_df.iterrows():
            stid = row["stid"]
            lat = row["latitude"]
            lon = row["longitude"]

            if (grid_id, stid, lat, lon) in station_index_cache:
                iy, ix = station_index_cache[(grid_id, stid, lat, lon)]
            else:
                iy, ix = ll_to_index(lat, lon, lats, lons)
                station_index_cache[(grid_id, stid, lat, lon)] = (iy, ix)
            if getattr(config, 'REGION', 'alaska') == 'hawaii' and outside_hawaii_grid(lat, lon, lats, lons, iy, ix):
                continue

            spd_values = speed_array[:, iy, ix]
            dir_values = dir_array[:, iy, ix] if dir_array is not None else [None] * len(spd_values)

            for step, valid_time, spd, direc in zip(steps, valid_times, spd_values, dir_values):
                step_hr = int(step.total_seconds() / 3600)
                record = {
                    "station_id": stid,
                    "valid_time": valid_time,
                    "forecast_hour": step_hr,
                }
                if config.ELEMENT == "Wind":
                    record["wind_speed_kt"] = round(float(MS_to_KTS(spd)), 2)
                    if direc is not None:
                        record["wind_dir_deg"] = round(float(direc), 0)
                elif config.ELEMENT == "Gust":
                    record["wind_gust_kt"] = round(float(MS_to_KTS(spd)), 2)
                elif config.ELEMENT == "precip6hr":
                    record["precip6hr"] = round(float(MM_to_IN(spd)), 2)
                elif config.ELEMENT == "maxt":
                    record["maxt"] = round(float(K_to_F(spd)), 2)
                elif config.ELEMENT == "mint":
                    record["mint"] = round(float(K_to_F(spd)), 2)
                elif config.ELEMENT == "snow6hr":
                    record["snow6hr"] = round(float(M_to_IN(spd)), 1)
                elif config.ELEMENT == "rh":
                    record["rh"] = round(float(spd), 1)
                elif config.ELEMENT == "minrh":
                    record['minrh'] = round(float(spd), 1)
                    record.update(windows_by_end[valid_time])
                else:
                    record[spd_key] = float(spd)

                records.append(record)

    except Exception as e:
        print(f"❌ Failed to process {speed_file} + {dir_file}: {e}")
        # Stop this archive chunk rather than save an incomplete result after
        # a Python-level decoder/download failure.
        raise
    return pd.DataFrame.from_records(records)

def extract_ndfd_forecasts_parallel(speed_files, direction_files, station_df, tmp_dir):
    print(f"TMP dir is: {tmp_dir}")
    element_keys = config.NDFD_ELEMENT_STRINGS[config.ELEMENT]
    speed_with_time = sorted([(f, extract_timestamp(f)) for f in speed_files], key=lambda x: x[1])
    dir_with_time = sorted([(f, extract_timestamp(f)) for f in direction_files], key=lambda x: x[1])
    matched_pairs = []

    for speed_file, speed_time in speed_with_time:
        if len(element_keys) > 1:
            closest_match = None
            min_diff = pd.Timedelta("2 minutes")
            for dir_file, dir_time in dir_with_time:
                diff = abs(dir_time - speed_time)
                if diff <= min_diff:
                    closest_match = dir_file
                    min_diff = diff
            matched_pairs.append((speed_file, closest_match))
        else:
            matched_pairs.append((speed_file, None))

    results = []
    with ThreadPoolExecutor(max_workers=config.MAX_WORKERS) as executor:
        futures = [executor.submit(process_file_pair, s, d, station_df, tmp_dir, element_keys) for s, d in matched_pairs]
        for i, future in enumerate(as_completed(futures), 1):
            try:
                results.append(future.result())
            except Exception:
                for pending in futures:
                    pending.cancel()
                raise
            print(f"✅ Completed {i}/{len(matched_pairs)} file pairs.")
    
    return pd.concat(results, ignore_index=True)

def generate_model_date_range(model, config):
    cycle = config.HERBIE_CYCLES[model]
    start = pd.Timestamp(config.OBS_START)
    end = pd.Timestamp(config.OBS_END)
    return pd.date_range(start=start, end=end, freq=cycle)

def generate_chunked_date_range(model, chunk_start, chunk_end, config):
    cycle = config.HERBIE_CYCLES[model]
    return pd.date_range(start=chunk_start, end=chunk_end, freq=cycle)

def parse_forecast_hour(path: str) -> int:
    base = os.path.basename(path)

    # Try the most specific patterns first, then fall back:
    patterns = [
        r'\.f(\d{1,3})\.',            # ... .f060. ...
        r'wrfsfcf(\d{1,3})(?=\D|$)',  # ... wrfsfcf18[. or end]
        r'f(\d{1,3})(?=\D|$)',        # ... f18[. or end], generic fallback
    ]
    for pat in patterns:
        m = re.search(pat, base)
        if m:
            return int(m.group(1))

    raise ValueError(f"Could not extract forecast hour from filename: {base}")

def labels_for_24h_accum(fcst_hour: int):
    """
    Return possible index labels for a 24-h accumulation ending at fcst_hour.
    - For non-multiples of 24: "{fcst_hour-24}-{fcst_hour} hour acc fcst"
      e.g., 30 -> "6-30 hour acc fcst"
    - For multiples of 24: also include the "day" phrasing
      e.g., 24 -> "0-1 day acc fcst"; 48 -> "1-2 day acc fcst"
    """
    if fcst_hour == 0:
        return []  # no 24-h accumulation at t=0

    start = max(0, fcst_hour - 24)
    alts = [f"{start}-{fcst_hour} hour acc fcst"]

    if fcst_hour % 24 == 0:
        d_end = fcst_hour // 24
        d_start = d_end - 1
        alts.insert(0, f"{d_start}-{d_end} day acc fcst")

    return alts

def idx_accum_re(fcst_hour: int, interval: int):
    """
    Build a regex that matches ONLY lines like:
      ':<start>-<end> hour acc@(fcst,dt=<interval> hour),missing=<n>:'
    Returns None if fcst_hour < interval (no such accumulation).
    """
    if fcst_hour < interval:
        return None
    start = fcst_hour - interval
    # colon guards avoid accidental partial matches on other fields
    pat = rf":{start}-{fcst_hour}\s+hour\s+acc@\(\s*fcst\s*,\s*dt={interval}\s*hour\s*\),missing=\d+:"
    return re.compile(pat)

def labels_for_day_accum(fcst_hour: int, interval=24):
    """
    Return possible index labels for a 24, 48, or 72 hr accumulation ending at fcst_hour.
    - For non-multiples of 24: "{fcst_hour-24}-{fcst_hour} hour acc fcst"
      e.g., 30 -> "6-30 hour acc fcst"
    - For multiples of 24: also include the "day" phrasing
      e.g., 24 -> "0-1 day acc fcst"; 48 -> "1-2 day acc fcst"
    """
    if fcst_hour == 0:
        return []  # no 24-h accumulation at t=0

    start = max(0, fcst_hour - 24)
    alts = [f"{start}-{fcst_hour} hour acc fcst"]

    if fcst_hour % 24 == 0:
        d_end = fcst_hour // 24
        if interval == 24:
            d_start = d_end - 1
        elif interval == 48:
            d_start = d_end - 2
        elif interval == 72:
            d_start = d_end - 3
        if d_start < 0:
            print(f"You cannot have a negative day accumulation {d_start}.  Check your download_subset code in utils.py")
            return []
        else:
            alts.insert(0, f"{d_start}-{d_end} day acc fcst")

    return alts


def get_model_file_list(start, end, fcst_hours, cycle, base_url, element, model="nbm", domain="ak", member_id=None):
    """
    Plan operational NBM URLs. Other models retain their availability checks.

    Returns:
    - list[str] — HTTPS URLs to GRIB2 files
    """
    if domain == "ak":
        full_domain = "alaska"
        rrfs_res = "3km"
        rrfs_lev = "2dfld"
    elif domain == "co":
        full_domain = "conus"
        rrfs_res = "3km"
        rrfs_lev = "2dfld"
    elif domain == "hi":
        full_domain = "hawaii"
        rrfs_res = "2p5km"
        rrfs_lev = "2dfld"
    else:
        raise ValueError(f"Unsupported model domain: {domain}")
    if model == "hrrr" and domain == "hi":
        raise ValueError("HRRR is not available for Hawaii")
    init_times = pd.date_range(start=start, end=end, freq=cycle)
    if model == "nbm":
        designator = "blend"
        suite = "core"
    elif model == "nbm_exp":
        designator = "blend"
        suite = "core"
    elif model == 'hrrr':
        designator = 'hrrr'
    elif model == 'urma':
        designator = f'{domain}urma'
    elif model == 'nbmqmd':
        designator = "blend"
        suite = "qmd"
    elif model == 'nbmqmd_exp':
        designator = "blend"
        suite = "qmd"
    elif model == 'rrfs':
        designator = 'rrfs'
    else:
        print(f"url formatting for {base_url} for {model} not implemented. Check file name on AWS such as 'blend.t12z.f024.ak.grib2'.")
        raise NotImplementedError
        sys.exit()
    if member_id is not None and (model != "rrfs" or member_id not in config.RRFS_MEMBERS):
        raise ValueError("member_id must be an RRFS perturbed member (m001-m005)")
    file_urls = []
    for init in init_times:
        init_date = init.strftime("%Y%m%d")
        init_hour = init.strftime("%H")
        # skipping forecast hours if urma
        if model == 'urma':
            suffix = "2dvaranl_ndfd.grb2" if domain == "hi" else "2dvaranl_ndfd_3p0.grb2"
            relative_path = f"{designator}.{init_date}/{designator}.t{int(init_hour):02d}z.{suffix}"
            full_url = f"{base_url}/{relative_path}"
            idx_url = full_url + ".idx"
            try:
                r = requests.head(idx_url, timeout=5)
                if r.ok:
                    file_urls.append(full_url)
                else:
                    print(f"⚠️ Missing: {idx_url} — {r.status_code}")
            except requests.exceptions.RequestException as e:
                print(f"⚠️ Error accessing {idx_url}: {e}")
        # RRFS control and perturbations share decoding but use different paths.
        elif model == 'rrfs':
            for fh in fcst_hours:
                fxx = f"f{fh:03d}"
                relative_path = f"{designator}.{init_date}/{init_hour}/{designator}.t{init_hour}z.{rrfs_lev}.{rrfs_res}.{fxx}.{domain}.grib2"
                if member_id is not None:
                    relative_path = (f"rrfsens.{init_date}/{init_hour}/{member_id}/"
                                     f"rrfs.t{init_hour}z.{member_id}.{rrfs_lev}nomads."
                                     f"{rrfs_res}.{fxx}.{domain}.grib2")
                full_url = f"{base_url}/{relative_path}"
                idx_url = full_url + ".idx"
                try:
                    r = requests.head(idx_url, timeout=20)
                    if r.ok:
                        file_urls.append(full_url)
                    else:
                        print(f"⚠️ Missing: {idx_url} — {r.status_code}")
                except requests.exceptions.RequestException as e:
                    print(f"⚠️ Error accessing {idx_url}: {e}")
        else:
            for fh in fcst_hours:
                # Beyond F090, 24h QPF is only available at 00/12 UTC.
                if (model == 'nbmqmd' and element == 'precip24hr' and fh > 90
                        and (init.hour + fh) % 12 != 0):
                    continue
                # Longer snow percentiles switch to 00/12 UTC after F083.
                if (model == 'nbm' and element in ('snow24hr', 'snow48hr', 'snow72hr')
                        and fh > 83 and (init.hour + fh) % 12 != 0):
                    continue
                if (model == 'nbmqmd' and element in config.QMD_END_HOURS
                        and (init.hour + fh) % 24 != config.QMD_END_HOURS[element]):
                    continue
                if model == 'nbm':
                    fxx = f"f{fh:03d}"
                    relative_path = f"{designator}.{init_date}/{init_hour}/{suite}/{designator}.t{init_hour}z.{suite}.{fxx}.{domain}.grib2"
                elif model == "nbm_exp":
                    fxx = f"f{fh:03d}"
                    relative_path = f"{designator}.{init_date}/{init_hour}/{suite}/{designator}.t{init_hour}z.{suite}.{fxx}.{domain}.grib2"
                elif model == 'nbmqmd':
                    fxx = f"f{fh:03d}"
                    relative_path = f"{designator}.{init_date}/{init_hour}/{suite}/{designator}.t{init_hour}z.{suite}.{fxx}.{domain}.grib2"
                elif model == 'nbmqmd_exp':
                    fxx = f"f{fh:03d}"
                    relative_path = f"{designator}.{init_date}/{init_hour}/{suite}/{designator}.t{init_hour}z.{suite}.{fxx}.{domain}.grib2"
                elif model == 'hrrr':
                    fxx = f"f{fh:02d}"
                    relative_path = f"{designator}.{init_date}/{full_domain}/{designator}.t{init_hour}z.wrf{config.HERBIE_PRODUCTS[config.MODEL]}{fxx}.{domain}.grib2"
                full_url = f"{base_url}/{relative_path}"
                # The recovery pass must see even unavailable files. The actual
                # index GET replaces a redundant, failure-prone HEAD request.
                if model in ("nbm", "nbmqmd"):
                    file_urls.append(full_url)
                    continue
                idx_url = full_url + ".idx"

                try:
                    r = requests.head(idx_url, timeout=5)
                    if r.ok:
                        file_urls.append(full_url)
                    else:
                        print(f"⚠️ Missing: {idx_url} — {r.status_code}")
                except requests.exceptions.RequestException as e:
                    print(f"⚠️ Error accessing {idx_url}: {e}")
    #print(f"File urls are: {file_urls}")
    return file_urls


def download_subset(remote_url, local_filename, search_strings, model, element,
                    require_all_matches=True,
                    required_phrases=None,
                    exclude_phrases=None, *, request_attempts=5):
    """
    Download a subset of a GRIB2 file based on .idx entries matching search_strings.

    If model == "nbmqmd", apply special logic to match 24-hr APCP percentiles.
    """
    from nbm_deterministic import ELEMENTS, deterministic_ranges
    deterministic_qmd = model == "nbm" and element in ELEMENTS
    print(f"  > Downloading subset for {os.path.basename(remote_url)}")
    os.makedirs(os.path.dirname(local_filename), exist_ok=True)

    # Download .idx file
    idx_url = remote_url + ".idx"
    r = get_with_retry(idx_url, timeout=60, attempts=request_attempts)
    try:
        if not r.ok:
            if r.status_code != 404:
                raise RuntimeError(f"Could not get index file: {idx_url} (HTTP {r.status_code})")
            print(f'     ❌ Could not get index file: {idx_url} ({r.status_code} {r.reason})')
            return None
        lines = r.text.strip().split('\n')
    finally:
        r.close()
    matched_ranges = {}

    if deterministic_qmd:
        matched_ranges = deterministic_ranges(lines, element, parse_forecast_hour(remote_url))

    # Special handling for NBM QPF percentiles
    if model == "nbmqmd" or model == 'nbmqmd_exp':
        # Extract forecast hour from filename (e.g., f060)
        base = os.path.basename(remote_url)
        fcst_match = re.search(r"f(\d{3})", base)
        if not fcst_match:
            print("     ❌ Could not determine forecast hour from filename.")
            return None
        fcst_hour = int(fcst_match.group(1))
        tr_end = fcst_hour
        if element == "precip24hr":
            accum_alts = labels_for_day_accum(fcst_hour)
            if not accum_alts:
                # no 24-h accumulation at t=0
                print("     ℹ️ No 24-h accumulation at forecast hour 0")
                return None
            accum_str = accum_alts[0]
        elif element == 'precip6hr':
            tr_start = fcst_hour - 6
            accum_str = f"{tr_start}-{tr_end} hour acc fcst"
        elif element == "maxt":
            tr_start = fcst_hour - 18
            accum_str = f"{tr_start}-{tr_end} hour max fcst"
        elif element == "mint":
            tr_start = fcst_hour - 18
            accum_str = f"{tr_start}-{tr_end} hour min fcst"
        elif element == "rh":
            tr_start = fcst_hour - 6
            accum_str = f"{tr_end} hour fcst"
        elif element == "Wind":
            tr_start = tr_end
            accum_str = f"{tr_end} hour fcst"
        elif element == "Gust":
            tr_start = tr_end
            accum_str = f"{tr_end} hour fcst"
        else:
            raise NotImplementedError(f"Adjust your time step for {element} and {model} in download_subset in utils.py")
        #print(f"Search string is: {search_strings}")
        #print(f"Accum string is: {accum_str}")
        # Target percentiles
        # With this:
        target_perc_values = {5, 10, 25, 50, 75, 90, 95}
        # Compile search patterns
        search_exprs = [re.escape(s) for s in search_strings]
        search_pattern = re.compile("|".join(search_exprs))
        for n, line in enumerate(lines, start=1):
            if exclude_phrases and any(phrase in line for phrase in exclude_phrases):
                continue
            if not search_pattern.search(line):
                continue
            if accum_str not in line:
                continue
            #if not any(level in line for level in target_levels):
            #    continue
            last_token = line.split(":")[-1].strip()
            match = re.match(r"(\d+)% level", last_token)
            if not match or int(match.group(1)) not in target_perc_values:
                continue
            parts = line.split(':')
            rangestart = int(parts[1])

            if n < len(lines):
                parts_next = lines[n].split(':')
                rangeend = int(parts_next[1]) - 1
            else:
                rangeend = ''

            byte_range = f'{rangestart}-{rangeend}' if rangeend else f'{rangestart}-'
            matched_ranges[byte_range] = line

    if model in ["hrrr", "urma", "rrfs"] and element in ["precip6hr", "precip24hr", "snow6hr"]:
        base = os.path.basename(remote_url)
        try:
            fcst_hour = parse_forecast_hour(base)
        except ValueError:
            print("     ❌ Could not determine forecast hour from filename.")
            return None
        # These source fields are totals since initialization. Match a whole
        # index field: "0-51" must never also select "50-51" (one-hour QPF).
        # Accept both equivalent hour/day labels at 24-hour boundaries.
        accumulation_labels = {f"0-{fcst_hour} hour acc fcst"}
        if fcst_hour % 24 == 0:
            accumulation_labels.add(f"0-{fcst_hour // 24} day acc fcst")
        # Compile search patterns
        search_exprs = [re.escape(s) for s in search_strings]
        search_pattern = re.compile("|".join(search_exprs))
        for n, line in enumerate(lines, start=1):
            if exclude_phrases and any(phrase in line for phrase in exclude_phrases):
                continue
            if not search_pattern.search(line):
                continue
            if not accumulation_labels.intersection(field.strip() for field in line.split(":")):
                continue
            parts = line.split(':')
            rangestart = int(parts[1])

            if n < len(lines):
                parts_next = lines[n].split(':')
                rangeend = int(parts_next[1]) - 1
            else:
                rangeend = ''

            byte_range = f'{rangestart}-{rangeend}' if rangeend else f'{rangestart}-'
            matched_ranges[byte_range] = line

    if model in ["hrrr", "urma", "rrfs"] and element not in ["precip6hr", "precip24hr", "snow6hr"]:
        # Generic logic for other models: just match search strings
        exprs = {s: re.compile(re.escape(s)) for s in search_strings}
        matched_vars = set()
        #print(f"Expression is {exprs}")
        for n, line in enumerate(lines, start=1):
            if exclude_phrases and any(phrase in line for phrase in exclude_phrases):
                continue

            for search_str, expr in exprs.items():
                if expr.search(line):
                    matched_vars.add(search_str)
                    parts = line.split(':')
                    rangestart = int(parts[1])
                    if n < len(lines):
                        parts_next = lines[n].split(':')
                        rangeend = int(parts_next[1]) - 1
                    else:
                        rangeend = ''
                    byte_range = f'{rangestart}-{rangeend}' if rangeend else f'{rangestart}-'
                    matched_ranges[byte_range] = line

        if require_all_matches and len(matched_vars) != len(search_strings):
            print(f'      ⚠️ Not all variables matched! Found: {matched_vars}. Skipping {remote_url}.')
            return None
    if model in ["nbm", "nbm_exp"] and element not in config.PROBABILISTIC_ELEMENTS[model] and not deterministic_qmd:
        # Extract forecast hour from filename (e.g., f060)
        base = os.path.basename(remote_url)
        fcst_match = re.search(r"f(\d{3})", base)
        if not fcst_match:
            print("     ❌ Could not determine forecast hour from filename.")
            return None
        fcst_hour = int(fcst_match.group(1))
        # Generic logic for other models: just match search strings
        exprs = {s: re.compile(re.escape(s)) for s in search_strings}
        matched_vars = set()

        for n, line in enumerate(lines, start=1):
            if exclude_phrases and any(phrase in line for phrase in exclude_phrases):
                continue

            for search_str, expr in exprs.items():
                if expr.search(line):
                    matched_vars.add(search_str)
                    parts = line.split(':')
                    rangestart = int(parts[1])
                    if n < len(lines):
                        parts_next = lines[n].split(':')
                        rangeend = int(parts_next[1]) - 1
                    else:
                        rangeend = ''
                    byte_range = f'{rangestart}-{rangeend}' if rangeend else f'{rangestart}-'
                    matched_ranges[byte_range] = line

        if require_all_matches and len(matched_vars) != len(search_strings):
            print(f'      ⚠️ Not all variables matched! Found: {matched_vars}. Skipping {remote_url}.')
            return None 

    if model in ["nbm", "nbm_exp"] and element in config.PROBABILISTIC_ELEMENTS[model]:
        # Extract forecast hour from filename (e.g., f060)
        base = os.path.basename(remote_url)
        fcst_match = re.search(r"f(\d{3})", base)
        if not fcst_match:
            print("     ❌ Could not determine forecast hour from filename.")
            return None
        fcst_hour = int(fcst_match.group(1))

        if element == "snow24hr":
            accum_rx = idx_accum_re(fcst_hour, interval=24)
        elif element == "snow48hr":
            accum_rx = idx_accum_re(fcst_hour, interval=48)
        elif element == "snow72hr":
            accum_rx = idx_accum_re(fcst_hour, interval=72)
        elif element == "snow6hr":
            accum_rx = idx_accum_re(fcst_hour, interval=6)
        else:
            raise NotImplementedError(...)

        if accum_rx is None:
            print(f"     ℹ️ No {element} accumulation available at forecast hour {fcst_hour}")
            return None

        target_perc_values = {5, 10, 25, 50, 75, 90, 95}

        search_exprs = [re.escape(s) for s in search_strings]  # e.g., ["ASNOW", "surface"]
        search_pattern = re.compile("|".join(search_exprs))

        matched_ranges = {}
        for n, line in enumerate(lines, start=1):
            if exclude_phrases and any(p in line for p in exclude_phrases):
                continue
            if not search_pattern.search(line):
                continue
            # >>> strict match of annotated accumulation text <<<
            if not accum_rx.search(line):
                continue

            # keep only desired percentiles
            last_token = line.split(":")[-1].strip()
            m = re.match(r"(\d+)% level", last_token)
            if not m or int(m.group(1)) not in target_perc_values:
                continue

            parts = line.split(":")
            rangestart = int(parts[1])
            if n < len(lines):
                parts_next = lines[n].split(":")
                rangeend = int(parts_next[1]) - 1
            else:
                rangeend = ""
            byte_range = f"{rangestart}-{rangeend}" if rangeend else f"{rangestart}-"
            matched_ranges[byte_range] = line
    # Check if anything was found
    if not matched_ranges:
        print(f'      ❌ No matches found for {search_strings} for {remote_url} and {local_filename}')
        return None

    # Publish only a complete subset; never leave partial data at the final path.
    partial_filename = local_filename + ".part"
    try:
        with open(partial_filename, 'wb') as f_out:
            for byteRange in matched_ranges:
                r = get_with_retry(remote_url, headers={'Range': 'bytes=' + byteRange}, timeout=60, attempts=request_attempts)
                try:
                    if r.status_code in (200, 206):
                        f_out.write(r.content)
                    else:
                        raise RuntimeError(
                            f"Failed to download {remote_url} range {byteRange}: HTTP {r.status_code}"
                        )
                finally:
                    r.close()
        os.replace(partial_filename, local_filename)
    finally:
        if os.path.exists(partial_filename):
            os.remove(partial_filename)

    print(f'      ✅ Downloaded [{len(matched_ranges)}] fields from {os.path.basename(remote_url)} → {local_filename}')
    return local_filename


def parse_date_and_time_from_url(remote_url, model):
    url_parts = remote_url.split('/')
    if model == 'nbm':
        return url_parts[-4], url_parts[-3]
    elif model == 'nbm_exp':
        return url_parts[-4], url_parts[-3]
    elif model == 'nbmqmd': 
        return url_parts[-4], url_parts[-3]
    elif model == 'nbmqmd_exp': 
        return url_parts[-4], url_parts[-3]
    elif model == 'hrrr':
        return url_parts[-3].split('.')[-1], url_parts[-1].split('.')[1].replace('t', '').replace('z', '')
    elif model == 'rrfs':
        return re.search(r'rrfs(?:ens)?\.(\d{8})/', remote_url).group(1), url_parts[-1].split('.')[1].replace('t', '').replace('z', '')
    elif model == 'urma':
        return url_parts[-2].split('.')[-1], url_parts[-1].split('.')[1].replace('t', '').replace('z', '')
    else:
        raise ValueError(f"Unsupported date/time header parsing for model: {model} with url parts {url_parts}")


def extract_model_subset_parallel(file_urls, station_df, search_strings, element, model, config, *, recover=False):
    from grid_utils import grid_coordinates, outside_hawaii_grid
    from nbm_deterministic import ELEMENTS, decode_field
    rename_map = config.HERBIE_RENAME_MAP[element][model]
    conversion_map = config.HERBIE_UNIT_CONVERSIONS[element].get(model, {})
    print(f"Conversion map is: {conversion_map}")
    # Stage 1: Download all files in parallel
    local_files = []
    download_results = {}
    temp_download_dir = tempfile.mkdtemp(prefix="model_downloads_")
    print(f"📁 Using temp folder: {temp_download_dir}")

    def download_file(remote_url):
        try:
            return download_one(remote_url)
        except Exception as exc:
            if not recover:
                raise
            print(f"WARNING: download failed for {remote_url}: {exc}")
            return remote_url, None

    def download_one(remote_url):
        remote_file = os.path.basename(remote_url)
        date_tag, time_tag = parse_date_and_time_from_url(remote_url, model)
        #print(f"Date tag is: {date_tag} and time tag is {time_tag}")
        local_file = os.path.join(temp_download_dir, f"{date_tag}_{time_tag}_{remote_file}")  # or whatever your directory is
        # One HTTP attempt per recovery pass, not five nested retries.
        options = {"request_attempts": 1} if recover else {}
        if model == 'urma':
            result = download_subset(remote_url, local_file, search_strings,
                model=model, element=element, require_all_matches=True)
            if result is None:
                raise RuntimeError(f'URMA {element}: required fields unavailable in {remote_url}')
            return remote_url, result
        elif model == 'nbmqmd':
            downloaded_file = download_subset(
                remote_url=remote_url,
                **options,
                local_filename=local_file,
                search_strings=search_strings,
                model=model,
                element=element,
                require_all_matches=True,
                #required_phrases=config.HERBIE_REQUIRED_PHRASES[element][model],
                #exclude_phrases=config.HERBIE_EXCLUDE_PHRASES[element][model],
            )
            return (remote_url, downloaded_file)
        elif model == 'nbmqmd_exp':
            downloaded_file = download_subset(
                remote_url=remote_url,
                **options,
                local_filename=local_file,
                search_strings=search_strings,
                model=model,
                element=element,
                require_all_matches=True,
                #required_phrases=config.HERBIE_REQUIRED_PHRASES[element][model],
                #exclude_phrases=config.HERBIE_EXCLUDE_PHRASES[element][model],
            )
            return (remote_url, downloaded_file)
        else:          
            downloaded_file = download_subset(
                remote_url=remote_url,
                **options,
                local_filename=local_file,
                search_strings=search_strings,
                model=model,
                element=element,
                require_all_matches=True,
                required_phrases=config.HERBIE_REQUIRED_PHRASES[element][model],
                exclude_phrases=config.HERBIE_EXCLUDE_PHRASES[element][model],
            )
            return (remote_url, downloaded_file)

    print("📥 Starting parallel downloads...")
    with ThreadPoolExecutor(max_workers=config.MAX_WORKERS) as executor:
        futures = [executor.submit(download_file, url) for url in file_urls]
        downloaded_files = []
        for i, future in enumerate(as_completed(futures), 1):
            try:
                remote_url, local_file = future.result()
            except Exception:
                for pending in futures:
                    pending.cancel()
                raise
            if local_file:
                downloaded_files.append(local_file)
                print(f"✅ Downloaded {len(downloaded_files)}/{len(file_urls)} files.")

    print(f"📂 {len(downloaded_files)} files downloaded. Now starting data extraction...")

    # Stage 2: Process each file (could also be parallel if needed, but safe to do serially)
    station_index_cache = {}  # move it here so it's scoped properly
    all_records = []
    # probabilistic data is processed differently due to issues with cfgrib
    if model == 'urma':
        from urma_surface import decode_surface, decode_wind
        from urma_grid_cache import station_indices
        cache_dir = Path(config.OBS)/'urma_grid_indices'
        for local_file in downloaded_files:
            with pygrib.open(local_file) as messages:
                fields = list(messages)
                if element == 'Wind':
                    valid_time, arrays = decode_wind(fields)
                else:
                    valid_time, values, column = decode_surface(fields, element)
                    arrays = {column: values}
                lats, lons = fields[0].latlons()
                lats, lons, grid_id = grid_coordinates(lats, lons)
                indices = station_indices(lats, lons, grid_id, station_df, cache_dir)
                frame = pd.DataFrame(dict(station_id=station_df.stid.to_numpy(),
                    init_time=valid_time, valid_time=valid_time, forecast_hour=0))
                for column, values in arrays.items():
                    frame[column] = values.ravel()[indices]
                if getattr(config, 'REGION', 'alaska') == 'hawaii':
                    distance = np.maximum(
                        np.abs(station_df.latitude.to_numpy(dtype=float)-lats.ravel()[indices]),
                        np.abs((station_df.longitude.to_numpy(dtype=float)-lons.ravel()[indices]+180)%360-180))
                    frame = frame.loc[distance <= 0.1]
                all_records.extend(frame.to_dict('records'))
    elif model == 'nbm' and element in ELEMENTS:
        for local_file in downloaded_files:
            mark = len(all_records)
            try:
                lead = parse_forecast_hour(local_file)
                with pygrib.open(local_file) as messages:
                    fields = list(messages)
                    if len(fields) != 1:
                        raise ValueError(f'Expected one deterministic {element} field in {local_file}')
                    message = fields[0]
                    reference, endpoint, values = decode_field(message, element, lead)
                    lats, lons = message.latlons()
                    lats, lons, grid_id = grid_coordinates(lats, lons)
                    values = values.reshape(lats.shape)
                    for _, row in station_df.iterrows():
                        stid, lat, lon = row['stid'], row['latitude'], row['longitude']
                        key = (grid_id, stid, lat, lon)
                        if key not in station_index_cache:
                            station_index_cache[key] = ll_to_index(lat, lon, lats, lons)
                        iy, ix = station_index_cache[key]
                        if getattr(config, 'REGION', 'alaska') == 'hawaii' and outside_hawaii_grid(lat, lon, lats, lons, iy, ix):
                            continue
                        all_records.append(dict(station_id=stid, init_time=reference,
                            valid_time=endpoint, forecast_hour=lead, **{element: float(values[iy, ix])}))
            except Exception as exc:
                if not recover:
                    raise
                del all_records[mark:]
                print(f"WARNING: failed to decode {local_file}: {exc}")
    elif model not in  ['nbmqmd', 'nbmqmd_exp'] and element not in config.PROBABILISTIC_ELEMENTS[model]:
        print(f"{element} not a probabilistic element for {model}")
        for i, local_file in enumerate(downloaded_files):
            mark = len(all_records)
            print(f"Now processing {local_file}...")
            try:
                if model == "nbm":
                    ds = xr.open_dataset(
                        local_file,
                        engine="cfgrib",
                        backend_kwargs={
                            "indexpath": "",
                            "errors": "ignore"
                            },
                        decode_timedelta=True,
                    )
                elif model == "hrrr":
                    ds = xr.open_dataset(
                        local_file,
                        engine="cfgrib",
                        backend_kwargs={
                            "indexpath": "",
                            "errors": "ignore"
                            },
                        decode_timedelta=True,
                    )
                elif model == "rrfs":
                    ds = xr.open_dataset(
                        local_file,
                        engine="cfgrib",
                        backend_kwargs={
                            "indexpath": "",
                            "errors": "ignore"
                            },
                        decode_timedelta=True,
                    )
                elif model == "nbm_exp":
                    ds = xr.open_dataset(
                        local_file,
                        engine="cfgrib",
                        backend_kwargs={
                            "indexpath": "",
                            "errors": "ignore"
                            },
                        decode_timedelta=True,
                    )
                else:
                    print(f"Model is {model} so will use cfgrib with keys: typeOfLevel:heightAboveGround, stepType: instant, level:10.  This may need to change if using different field or model that is not URMA")
                    ds = xr.open_dataset(
                        local_file,
                        engine="cfgrib",
                        backend_kwargs={
                            "filter_by_keys": {
                                "typeOfLevel": "heightAboveGround",
                                "stepType": "instant",
                                "level": 10
                            },
                            "indexpath": "",
                            "errors": "ignore"
                        },
                        decode_timedelta=True
                    )
                if recover and model == "nbm" and element == "Wind":
                    missing = set(rename_map).difference(ds.data_vars)
                    if missing:
                        raise ValueError(f"Missing wind fields: {sorted(missing)}")
                lats = ds.latitude.values
                lons = ds.longitude.values  # wrap longitude
                #print(f"We are looking at other lons...")
                #print(f"Lons are: {lons[150,150]}")
                #tree, grid_shape = build_kdtree(lats, lons)
                lats, lons, grid_id = grid_coordinates(lats, lons)
                valid_time = pd.to_datetime(ds.valid_time.values)
                if model == 'nbm':
                    forecast_hour = int(re.search(r"\.f(\d{3})\.", os.path.basename(local_file)).group(1))
                elif model == 'nbm_exp':
                    forecast_hour = int(re.search(r"\.f(\d{3})\.", os.path.basename(local_file)).group(1))
                elif model == 'hrrr':
                    match = re.search(r"f(\d{2,3})", os.path.basename(local_file))
                    if match:
                        forecast_hour = int(match.group(1))
                    else:
                        raise ValueError(f"Could not extract forecast hour from {local_file}")
                elif model == 'rrfs':
                    match = re.search(r"f(\d{2,3})", os.path.basename(local_file))
                    if match:
                        forecast_hour = int(match.group(1))
                    else:
                        raise ValueError(f"Could not extract forecast hour from {local_file}")
                elif model == 'urma':
                    forecast_hour = 0
                else:
                    print(f'File pattern matching not yet set up for {model}')
                    raise NotImplementedError

                for _, row in station_df.iterrows():
                    stid = row["stid"]
                    lat, lon = row["latitude"], row["longitude"]

                    if (grid_id, stid, lat, lon) in station_index_cache:
                            iy, ix = station_index_cache[(grid_id, stid, lat, lon)]
                    else:
                        #iy, ix = query_kdtree(tree, grid_shape, lat, lon)
                        iy, ix = ll_to_index(lat, lon, lats, lons)
                        station_index_cache[(grid_id, stid, lat, lon)] = (iy, ix)
                    if getattr(config, 'REGION', 'alaska') == 'hawaii' and outside_hawaii_grid(lat, lon, lats, lons, iy, ix):
                        continue

                    record = {
                        "station_id": stid,
                        "init_time": valid_time - pd.to_timedelta(forecast_hour, unit="h"),
                        "valid_time": valid_time,
                        "forecast_hour": forecast_hour,
                    }
                    if model == 'nbm' or model == 'urma' or model == "nbm_exp":
                        for grib_var, renamed_var in rename_map.items():
                            if grib_var not in ds:
                                continue
                            val = ds[grib_var].values.reshape(lats.shape)[iy, ix]
                            factor = conversion_map.get(renamed_var, 1.0)
                            if pd.notnull(val):
                                if "deg" in renamed_var:
                                    record[renamed_var] = round(float(val), 0)
                                else:
                                    record[renamed_var] = round(float(val * factor), 2)

                        all_records.append(record)

                    elif model == 'hrrr':
                        if element == "Wind":
                            u = v = None  # Default to None in case either component is missing

                            for grib_var, renamed_var in rename_map.items():
                                if grib_var not in ds:
                                    continue
                                val = ds[grib_var].values.reshape(lats.shape)[iy, ix]
                                factor = conversion_map.get(renamed_var, 1.0)
                                val = val * factor if pd.notnull(val) else None

                                if renamed_var == "u_wind":
                                    u = val
                                elif renamed_var == "v_wind":
                                    v = val
                                else:
                                    if val is not None:
                                        record[renamed_var] = round(float(val), 2)

                            # If both u and v exist, compute speed and direction
                            if u is not None and v is not None:
                                speed = np.sqrt(u**2 + v**2)
                                direction = (270 - np.degrees(np.arctan2(v, u))) % 360
                                record["wind_dir_deg"] = round(float(direction), 0)
                                record["wind_speed_kt"] = round(float(speed), 2)

                            all_records.append(record)  
                        elif element == 'precip6hr':
                            for grib_var, renamed_var in rename_map.items():
                                if grib_var not in ds:
                                    continue
                                val = MM_to_IN(ds[grib_var].values.reshape(lats.shape)[iy, ix])
                                record[renamed_var] = float(val)

                            all_records.append(record)   
                        elif element == 'snow6hr':
                            for grib_var, renamed_var in rename_map.items():
                                if grib_var not in ds:
                                    continue
                                val = M_to_IN(ds[grib_var].values.reshape(lats.shape)[iy, ix])
                                record[renamed_var] = float(val)

                            all_records.append(record)
                        elif element == 'temp2m':
                            for grib_var, renamed_var in rename_map.items():
                                if grib_var not in ds:
                                    continue
                                kelvin = ds[grib_var].values.reshape(lats.shape)[iy, ix]
                                record[renamed_var] = round(float((kelvin - 273.15) * 1.8 + 32), 2)
                            all_records.append(record)
                        elif element == 'rh':
                            for grib_var, renamed_var in rename_map.items():
                                if grib_var not in ds:
                                    continue
                                val = ds[grib_var].values.reshape(lats.shape)[iy, ix]
                                record[renamed_var] = round(float(val), 1)

                            all_records.append(record)
                    elif model == 'rrfs':
                        if element == "Wind":
                            u = v = None  # Default to None in case either component is missing

                            for grib_var, renamed_var in rename_map.items():
                                if grib_var not in ds:
                                    continue
                                val = ds[grib_var].values.reshape(lats.shape)[iy, ix]
                                factor = conversion_map.get(renamed_var, 1.0)
                                val = val * factor if pd.notnull(val) else None

                                if renamed_var == "u_wind":
                                    u = val
                                elif renamed_var == "v_wind":
                                    v = val
                                else:
                                    if val is not None:
                                        record[renamed_var] = round(float(val), 2)

                            # If both u and v exist, compute speed and direction
                            if u is not None and v is not None:
                                speed = np.sqrt(u**2 + v**2)
                                direction = (270 - np.degrees(np.arctan2(v, u))) % 360
                                record["wind_dir_deg"] = round(float(direction), 0)
                                record["wind_speed_kt"] = round(float(speed), 2)

                            all_records.append(record)  
                        elif element == 'precip6hr':
                            for grib_var, renamed_var in rename_map.items():
                                if grib_var not in ds:
                                    continue
                                val = MM_to_IN(ds[grib_var].values.reshape(lats.shape)[iy, ix])
                                record[renamed_var] = float(val)

                            all_records.append(record)   
                        elif element == 'snow6hr':
                            for grib_var, renamed_var in rename_map.items():
                                if grib_var not in ds:
                                    continue
                                val = M_to_IN(ds[grib_var].values.reshape(lats.shape)[iy, ix])
                                record[renamed_var] = float(val)

                            all_records.append(record)
                        elif element == 'temp2m':
                            for grib_var, renamed_var in rename_map.items():
                                if grib_var not in ds:
                                    continue
                                kelvin = ds[grib_var].values.reshape(lats.shape)[iy, ix]
                                record[renamed_var] = round(float((kelvin - 273.15) * 1.8 + 32), 2)
                            all_records.append(record)
                        elif element == 'rh':
                            for grib_var, renamed_var in rename_map.items():
                                if grib_var not in ds:
                                    continue
                                val = ds[grib_var].values.reshape(lats.shape)[iy, ix]
                                record[renamed_var] = round(float(val), 1)

                            all_records.append(record)              
            except Exception as e:
                if recover:
                    del all_records[mark:]
                print(f"❌ Failed to process {local_file}: {e}")
    # using pygrib to process nbmqmd files
    else:
        print(f"{element} is probabilistic for {model} so handling accordingly")
        for local_file in downloaded_files:
            mark = len(all_records)
            print(f"Now processing {local_file}...")

            try:
                if model in ['nbmqmd', 'nbmqmd_exp', 'nbm', 'nbm_exp']:
                    forecast_hour = int(re.search(r"\.f(\d{3})\.", os.path.basename(local_file)).group(1))

                    grib_fields = {}
                    valid_time = None
                    lats, lons = None, None

                    with pygrib.open(local_file) as grbs:
                        for i, g in enumerate(grbs):
                            # Extract lat/lon from the first record
                            if lats is None or lons is None:
                                try:
                                    lats, lons = g.latlons()
                                except Exception:
                                    pass  # Some messages might not support latlons()

                            # Read timestamps only from the percentile fields being archived.
                            if hasattr(g, "percentileValue"):
                                reference, endpoint = percentile_times(g, forecast_hour)
                                if valid_time is not None and (init_time, valid_time) != (reference, endpoint):
                                    raise ValueError("Percentile messages have inconsistent GRIB timestamps")
                                init_time, valid_time = reference, endpoint
                                grib_fields[int(g.percentileValue)] = g.values

                    if valid_time is None:
                        raise ValueError(f"No percentile timestamps found in {local_file}")
                    if recover and not {5, 10, 25, 50, 75, 90, 95}.issubset(grib_fields):
                        raise ValueError(f"Incomplete percentile set in {local_file}")

                    lats, lons, grid_id = grid_coordinates(lats, lons)
                    # Process all stations
                    for _, row in station_df.iterrows():
                        stid = row["stid"]
                        lat, lon = row["latitude"], row["longitude"]

                        if (grid_id, stid, lat, lon) in station_index_cache:
                            iy, ix = station_index_cache[(grid_id, stid, lat, lon)]
                        else:
                            iy, ix = ll_to_index(lat, lon, lats, lons)
                            station_index_cache[(grid_id, stid, lat, lon)] = (iy, ix)
                        if getattr(config, 'REGION', 'alaska') == 'hawaii' and outside_hawaii_grid(lat, lon, lats, lons, iy, ix):
                            continue

                        record = {
                            "station_id": stid,
                            "init_time": init_time,
                            "valid_time": valid_time,
                            "forecast_hour": forecast_hour,
                        }

                        for perc, values in grib_fields.items():
                            if element == "precip24hr":
                                record[f"qpf_p{perc}"] = round(float(values.reshape(lats.shape)[iy, ix] * conversion_map[element]), 2)
                            elif element == "precip6hr":
                                record[f"qpf_p{perc}"] = round(float(values.reshape(lats.shape)[iy, ix] * conversion_map[element]), 2)
                            elif element == "maxt":
                                record[f"maxt_p{perc}"] = round(float(K_to_F(values.reshape(lats.shape)[iy, ix])), 2)
                            elif element == "mint":
                                record[f"mint_p{perc}"] = round(float(K_to_F(values.reshape(lats.shape)[iy, ix])), 2)
                            elif element == "rh":
                                record[f"rh_p{perc}"] = round(float(values.reshape(lats.shape)[iy, ix]), 2)
                            elif element == "Wind":
                                record[f"wind_p{perc}"] = round(float(MS_to_KTS(values.reshape(lats.shape)[iy, ix])), 2)
                            elif element == "Gust":
                                record[f"gust_p{perc}"] = round(float(MS_to_KTS(values.reshape(lats.shape)[iy, ix])), 2)
                            elif element.startswith("snow"):
                                record[f"snow_p{perc}"] = round(float(M_to_IN(values.reshape(lats.shape)[iy, ix])), 1)
                            else:
                                raise NotImplementedError(
                                    f"Unit conversions not set up for {element} in {model}. "
                                    f"Check HERBIE_UNIT_CONVERSIONS in archiver_config.py"
                                )

                        all_records.append(record)

                else:
                    raise NotImplementedError(f"Probabilistic file processing not yet set up for {model}")

                # Free memory
                gc.collect()

            except Exception as e:
                if recover:
                    del all_records[mark:]
                print(f"❌ Failed to process {local_file}: {e}")
    # A Windows file lock during disposable-file cleanup must not prevent
    # successfully extracted forecasts from reaching the archive writer.
    from temp_cleanup import cleanup_model_downloads
    cleanup_model_downloads(temp_download_dir)
    df = pd.DataFrame.from_records(all_records)
    # logic for creating accum intervals from total precip for models that output only tp
    if model in ["hrrr", "rrfs"] and element == "precip6hr":
        # Pick the cumulative column name produced by your rename_map
        candidates = ["precip_accum", "total_precip", "precip_total", "tp_total", "APCP_total"]
        total_col = next((c for c in candidates if c in df.columns), None)
        if total_col is not None:
            df = add_interval_precip_from_total(
                df, total_col=total_col, out_col="precip_6h", hours=6,
                group_cols=("station_id", "init_time")
            )
    if model in ["hrrr", "rrfs"] and element == "snow6hr":
        # Pick the cumulative column name produced by your rename_map
        candidates = ["snow_accum", "total_snow", "snow_total", "tp_total", "ASNOW_total"]
        total_col = next((c for c in candidates if c in df.columns), None)
        if total_col is not None:
            df = add_interval_precip_from_total(
                df, total_col=total_col, out_col="snow_6h", hours=6,
                group_cols=("station_id", "init_time")
            )
    return df



