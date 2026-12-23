import argparse
import tempfile
from model_archiver import ModelArchiver
import archiver_config as config
import pandas as pd
from pathlib import Path
from dateutil.relativedelta import relativedelta
import shutil
import os
import sys

# setting temp file dir
os.makedirs(config.TMP, exist_ok=True)
tempfile.tempdir = config.TMP

def run_monthly_archiving(start, end, model_name, element, use_local, region='alaska'):
    config.configure_region(region)
    tempfile.tempdir = config.TMP

    # Normalize to match config keys
    model = model_name.lower()
    from nbm_deterministic import ELEMENTS, source_model
    if element.lower() == "wind":
        element = element.capitalize()  # "wind" → "Wind", etc.
    elif model == 'urma':
        element = 'Gust' if element.lower() == 'gust' else element.lower()
    elif element.lower() in ELEMENTS:
        element = element.lower()
    # Validate
    if model not in config.HERBIE_MODELS:
        print(f"❌ Model '{model}' not recognized. Valid options: {config.HERBIE_MODELS}")
        sys.exit(1)
    if element not in config.AVAILABLE_FIELDS[model]:
        print(f"{element} not found in AVAILABLE_FIELDS for {model} in archiver_config! Must be one of: {list(config.AVAILABLE_FIELDS[model])}.") 
        print('Check spelling and capitalization or set up archiver for your requested variable')
        sys.exit(1)
        # Checking for correct NBM run time if necessary
    source = source_model(model, element)
    if model in ['nbm', 'nbm_exp', 'nbmqmd', 'nbmqmd_exp']:
        if start.hour not in config.NBM_START_HOURS[source]:
            print(f"Start hour for {model} {element} must be one of {config.NBM_START_HOURS[source]}")
            sys.exit(1)
        if end.hour not in config.NBM_START_HOURS[source]:
            print(f"End hour for {model} {element} must be one of {config.NBM_START_HOURS[source]}")
            sys.exit(1)

    if use_local:
        config.USE_CLOUD_STORAGE = False
        print("📁 Local storage enabled (S3 writing disabled).")
    else:
        config.USE_CLOUD_STORAGE = True

    config.MODEL = model
    config.ELEMENT = element

    if start > end:
        raise ValueError("start must not be after end")
    if model in ["rrfs", "rrfsens", "hrrr"] and (
        start.hour % 6 or start.minute or start.second or start.microsecond
    ):
        raise ValueError("Start must be a 00/06/12/18 UTC cycle")

    archiver = ModelArchiver(
        config,
        start=start.strftime("%Y%m%d%H%M"),
        wxelement=element,
    )
    unresolved = 0
    current = start
    while current <= end:
        # Save each UTC day independently, retaining monthly output files.
        chunk_end = current.normalize() + pd.Timedelta(days=1) - pd.Timedelta(minutes=1)

        if chunk_end > end:
            chunk_end = end

        print(f"\n📆 Processing {model_name.upper()} {element} from {current:%Y-%m-%d} to {chunk_end:%Y-%m-%d}")
        file_urls = archiver.fetch_file_list(current, chunk_end)
        #print(f'File urls are: {file_urls}')
        if not file_urls:
            print("⚠️ No files found for this chunk.")
        else:
            try:
                df = archiver.process_files(file_urls)
                unresolved += getattr(archiver, "unresolved_leads", 0)
            except Exception:
                print(f"ERROR: {model} {element} chunk {current} through {chunk_end} "
                      f"was not saved. Restart with --start {current:%Y%m%d%H%M}; "
                      "previously saved days remain in the monthly archive.")
                raise
            #print(f'Dataframe is: {df.head(10)}')
            #df.to_csv('test.csv')
            if df.empty:
                print("⚠️ No data extracted for this chunk.")
            else:
                dedup_columns = ["station_id", "init_time", "valid_time", "forecast_hour"]
                if "member_id" in df.columns:
                    dedup_columns.append("member_id")
                if config.USE_CLOUD_STORAGE:
                    s3_path = f"{config.S3_URLS[config.MODEL]}{current.year}_{current.month:02d}_{model}_{element.lower()}_archive.parquet"
                    archiver.write_to_s3(df, s3_path, dedup_columns=dedup_columns)
                else:
                    local_path = os.path.join(
                        config.MODEL_DIR,
                        model,
                        element.lower(),
                        f"{current.year}_{current.month:02d}_archive.parquet"
                    )
                    archiver.write_local_output(
                        df,
                        local_path,
                        dedup_columns=dedup_columns,
                    )

        shutil.rmtree(config.TMP, ignore_errors=True)
        os.makedirs(config.TMP, exist_ok=True)

        # Keep cycle alignment across calendar month boundaries.
        cycle = pd.Timedelta(config.HERBIE_CYCLES[source])
        current = current + ((chunk_end - current) // cycle + 1) * cycle

    if unresolved:
        raise RuntimeError(f"{model} {element}: {unresolved} unresolved leads. "
                           "Complete leads were retained. See the cycle and lead errors above.")

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Model Archiver")
    parser.add_argument("--start", required=True, help="Start datetime (e.g. 2022-01-01)")
    parser.add_argument("--end", required=True, help="End datetime (e.g. 2022-02-01)")
    parser.add_argument("--model", required=True, help="Model name (e.g. nbm, gfs, hrrrak)")
    parser.add_argument("--element", required=True, help="Forecast element (e.g. Wind, Gust, Temperature)")
    parser.add_argument(
        "--local",
        action="store_true",
        help="If set, store output locally instead of S3 (overrides USE_CLOUD_STORAGE)"
    )

    parser.add_argument("--region", choices=["alaska", "hawaii", "ak", "hi"], default="alaska")
    args = parser.parse_args()
    start = pd.to_datetime(args.start)
    end = pd.to_datetime(args.end)
    #print(args.element.title())

    run_monthly_archiving(start, end, args.model, args.element, args.local, args.region)
