import argparse
import pandas as pd
from dateutil.relativedelta import relativedelta
import os
#import shutil
import sys
import archiver_config as config
from obs_archiver import ObsArchiver

def run_monthly_obs_archiving(start, end, element, use_local, region='alaska'):
    config.configure_region(region)
    if element.lower() == "wind":
        element = element.capitalize()  # "wind" → "Wind", etc.
    elif element.lower() in ('minrh', 'temp2m'):
        element = element.lower()
    if element not in config.OBS_VARS:
        print(f"❌ Element '{element}' not recognized. Valid options: {list(config.OBS_VARS.keys())}")
        sys.exit(1)

    if use_local:
        config.USE_CLOUD_STORAGE = False
        print("📁 Local storage enabled (S3 writing disabled).")
    else:
        config.USE_CLOUD_STORAGE = True

    # Values and metadata can change when a window is fetched again. Existing
    # precipitation files already have end_time, so use that key rather than
    # a new column that would be null for every legacy row during a merge.
    dedup_columns = (
        ["stid", "date", "window_start", "window_end"]
        if element in ("maxt", "mint", "minrh") else
        ["stid", "accum_hours", "end_time"]
        if element in ("precip6hr", "precip24hr") else
        ["stid", "valid_time"] if element == "temp2m" else None
    )

    config.ELEMENT = element
    archiver = ObsArchiver(config)
    stations = archiver.get_station_metadata()
    with open(os.path.join(config.OBS, "obs_stations_active.txt"),"w") as f:
        f.write(str(stations))
        f.close()
    current = start
    while current <= end:
        chunk_end = (current.to_period("M").end_time).floor("min")
        if chunk_end > end:
            chunk_end = end

        print(f"\n📆 Fetching OBS {element} from {current:%Y-%m-%d} to {chunk_end:%Y-%m-%d}")
        if element in ("Wind", "rh", "temp2m"):
            df = archiver.fetch_observations(stations, current.strftime("%Y%m%d%H%M"), chunk_end.strftime("%Y%m%d%H%M"))
        elif element == "precip24hr":
            df = archiver.fetch_precip_rolling(stations, current.strftime("%Y%m%d%H%M"), chunk_end.strftime("%Y%m%d%H%M"),accum_hours=24, step_hours=6)
        elif element == "precip6hr":
            df = archiver.fetch_precip_rolling(stations, current.strftime("%Y%m%d%H%M"), chunk_end.strftime("%Y%m%d%H%M"),accum_hours=6, step_hours=6)
        elif element == "maxt":
            df = archiver.fetch_tmax_12to06_timeseries(stations,current.strftime("%Y%m%d%H%M"), chunk_end.strftime("%Y%m%d%H%M"))
        elif element == "mint":
            df = archiver.fetch_tmin_00to18_timeseries(stations,current.strftime("%Y%m%d%H%M"), chunk_end.strftime("%Y%m%d%H%M"))
        elif element == 'minrh':
            df = archiver.fetch_minrh_18to06_timeseries(stations,current.strftime('%Y%m%d%H%M'),chunk_end.strftime('%Y%m%d%H%M'))
        if element == "temp2m" and not df.empty:
            df["valid_time"] = pd.to_datetime(df["valid_time"], utc=True).dt.as_unit("us")
        print(df.head(10))
        #df.to_csv("test_obs.csv")
        if df.empty:
            print("⚠️ No data extracted for this chunk.")
        else:
            # Also deduplicate a new batch before a file's first write.
            if dedup_columns:
                df = df.drop_duplicates(subset=dedup_columns, keep="last")

            if config.USE_CLOUD_STORAGE:
                s3_path = f"{config.S3_URLS['obs']}{current.year}_{current.month:02d}_obs_{element.lower()}_archive.parquet"
                archiver.write_to_s3(df, s3_path, dedup_columns=dedup_columns)
            else:
                local_path = os.path.join(
                    config.MODEL_DIR,
                    "obs",
                    element.lower(),
                    f"{current.year}_{current.month:02d}_archive.parquet"
                )
                archiver.write_local_output(df, local_path, dedup_columns=dedup_columns)

        #shutil.rmtree(config.TMP, ignore_errors=True)
        #os.makedirs(config.TMP, exist_ok=True)

        current = chunk_end + pd.Timedelta(minutes=1)

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Observation Archiver")
    parser.add_argument("--start", required=True, help="Start datetime (e.g. 2022-01-01)")
    parser.add_argument("--end", required=True, help="End datetime (e.g. 2022-03-01)")
    parser.add_argument("--element", required=True, help="Observation element (e.g. Wind)")
    parser.add_argument(
        "--local",
        action="store_true",
        help="If set, store output locally instead of S3"
    )

    parser.add_argument("--region", choices=["alaska", "hawaii", "ak", "hi"], default="alaska")
    args = parser.parse_args()
    start = pd.to_datetime(args.start)
    end = pd.to_datetime(args.end)

    run_monthly_obs_archiving(start, end, args.element, args.local, args.region)
