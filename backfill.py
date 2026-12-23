"""Audit source grids or derived REFS cases. Dates are inclusive UTC days.
Dry run by default. See BACKFILL.md before using --apply.
"""
import argparse
import os
import time
from dataclasses import dataclass, field as default_field
from contextlib import contextmanager
from collections import defaultdict
from pathlib import Path

import pandas as pd

import archiver_config as cfg
from ensemble_processing import rebuild_intervals
from model_archiver import ModelArchiver, plan_urls
from nbm_deterministic import source_model
from nbm_recovery import lead_key
from refs_archive_io import filesystem, write_parquet
from region_config import normalize_region, refs_limits, region_root
from run_refs_processing import VALUES, process_range

SOURCES = ("nbm", "nbmqmd", "hrrr", "rrfs", "rrfsens")
ACCUM = {"precip6hr": "precip", "snow6hr": "snow"}


def duration(seconds):
    minutes, seconds = divmod(round(seconds), 60)
    hours, minutes = divmod(minutes, 60)
    return f"{hours:02d}:{minutes:02d}:{seconds:02d}"


def changed_rows(before, after, keys):
    """Count actual changes on common keys, treating paired nulls as equal."""
    if before.empty:
        return 0
    left, right = before.set_index(keys), after.set_index(keys)
    if not left.index.is_unique or not right.index.is_unique:
        raise ValueError("Cannot report row changes with duplicate keys")
    if not left.index.isin(right.index).all():
        raise ValueError("Archive update would lose existing keys")
    right = right.reindex(left.index)
    left, right = left.align(right, join="outer", axis=1)
    same = left.eq(right).fillna(False) | (left.isna() & right.isna())
    return int((~same.all(axis=1)).sum())


@dataclass
class Report:
    # A lagged source grid may be visited by two adjacent REFS months.
    gaps: set = default_field(default_factory=set)
    remaining: set = default_field(default_factory=set)
    refs_missing: int = 0
    refs_left: int = 0
    extracted: int = 0
    added: int = 0
    updated: int = 0

    def saved(self, path, before, total, updated, derived=False):
        if not derived:
            self.added += total - before
            self.updated += updated
        print(f"Saved {path} | existing {before:,} | added {total-before:,} | "
              f"updated {updated:,} | total {total:,}", flush=True)

    def summary(self, args):
        if args.apply:
            print(f"Source rows | extracted {self.extracted:,} | added {self.added:,} | "
                  f"updated {self.updated:,}")
            print(f"Source grids | recovered {len(self.gaps-self.remaining):,} | "
                  f"unresolved {len(self.remaining):,}")
            if args.model == "refs":
                print(f"REFS cases | recovered {self.refs_missing-self.refs_left:,} | "
                      f"unresolved {self.refs_left:,}")
        else:
            print(f"Dry run | {len(self.gaps):,} unique source grids need repair")
            if args.model == "refs":
                print(f"REFS cases needing repair: {self.refs_missing:,}")


def read(path, profile):
    fs, key = filesystem(path, profile)
    if not fs.exists(key):
        return pd.DataFrame()
    with fs.open(key, "rb") as stream:
        return pd.read_parquet(stream)


def source_path(root, model, field, month, profile):
    nested = f"{root}/{model}/{field}/{month}_archive.parquet"
    if root.startswith("s3://"):
        fs, key = filesystem(nested, profile)
        if not fs.exists(key):
            return f"{root}/{model}/{month}_{model}_{field}_archive.parquet"
    return nested


def fields(model, field):
    if model in ("rrfs", "rrfsens", "hrrr"):
        if field in ACCUM:
            return [ACCUM[field] + "_accum"]
        return VALUES[field] + (["wind_dir_deg"] if field == "wind" else [])
    if model == "nbm" and not field.startswith("snow"):
        return ["wind_speed_kt", "wind_gust_kt", "wind_dir_deg"] if field == "wind" else [field]
    prefix = "snow" if field.startswith("snow") else "qpf" if field.startswith("precip") else field
    return [f"{prefix}_p{p}" for p in (5, 10, 25, 50, 75, 90, 95)]


def normalize(df):
    for col in ("init_time", "valid_time"):
        df[col] = pd.to_datetime(df[col], utc=True).dt.tz_localize(None)
    return df


def coverage(old, model, field, wanted):
    """Use a cycle's historical station union, not today's active inventory."""
    if old.empty:
        return set()
    normalize(old)
    keys = ["init_time", "forecast_hour"]
    if model == "rrfsens":
        keys.append("member_id")
    part = old[old.init_time.isin({k[0] for k in wanted})]
    if part.empty:
        return set()
    if part.duplicated(keys + ["station_id"]).any():
        raise ValueError("Duplicate source keys. Resolve duplicates before backfill.")
    sizes = part.groupby("init_time").station_id.nunique()
    required = fields(model, field)
    if not set(required).issubset(part.columns):
        return set()
    ok = (part.valid_time == part.init_time + pd.to_timedelta(part.forecast_hour, unit="h"))
    ok &= part[required].notna().all(axis=1)
    complete = set()
    for key, count in part[ok].groupby(keys).station_id.nunique().items():
        if count == sizes[key[0]]:
            complete.add(key if len(key) == 3 else (*key, None))
    return complete


def merge_source(old, fresh, model, field):
    """Prefer existing non-null values, repairing only missing values and timestamps."""
    fresh = normalize(fresh)
    keys = ["init_time", "forecast_hour", "station_id"]
    if model == "rrfsens":
        keys.append("member_id")
    if old.empty:
        return rebuild_intervals(fresh, model, field), 0
    old = normalize(old)
    runs = fresh.init_time.unique()
    mask = old.init_time.isin(runs)
    # Historical snapshots can have a smaller inventory than current metadata.
    # Keep each established cycle's station set stable across repeated passes.
    known = old.loc[mask, ["init_time", "station_id"]].drop_duplicates()
    matched = fresh.merge(known, on=["init_time", "station_id"], how="left", indicator=True)
    fresh = fresh.loc[(~matched.init_time.isin(known.init_time) | matched._merge.eq("both")).to_numpy()]
    prior = old[mask].set_index(keys)
    incoming = fresh.set_index(keys)
    if not incoming.index.is_unique:
        raise ValueError("Duplicate recovered source keys")
    common = prior.index.intersection(incoming.index)
    prior.loc[common, "valid_time"] = incoming.loc[common, "valid_time"]
    joined = prior.combine_first(incoming).reset_index()
    if model in ("rrfs", "rrfsens", "hrrr") and field in ACCUM:
        prefix = ACCUM[field]
        col = prefix + "_6h"
        # Rebuild intervals that now have both endpoints; retain independent
        # historical interval values when a cumulative endpoint is absent.
        before = joined.set_index(keys)[col] if col in joined else None
        joined = rebuild_intervals(joined, model, field)
        if before is not None:
            joined = joined.set_index(keys)
            joined[col] = joined[col].fillna(before)
            joined = joined.reset_index()
    changed = changed_rows(old[mask], joined, keys)
    return pd.concat([old[~mask], joined], ignore_index=True), changed


def schedule(model, element, cycles, leads, members):
    cfg.MODEL = model
    selected = {}
    if not cycles:
        return selected
    planned = plan_urls(cfg, element, min(cycles), max(cycles))
    groups = planned if model == "rrfsens" else {None: planned}
    for member, urls in groups.items():
        if members and member not in members:
            continue
        for url in urls:
            init, hour = lead_key(url)
            if init in cycles and (not leads or hour in leads):
                selected[init, hour, member] = url
    return selected


def repair(args, model, element, plan):
    """Read one source month at a time and checkpoint each repaired UTC day."""
    cfg.MODEL, cfg.ELEMENT = model, element
    field = element.lower()
    arch = None
    by_month = defaultdict(dict)
    for key, url in plan.items():
        by_month[key[0].strftime("%Y_%m")][key] = url
    for month, wanted in sorted(by_month.items()):
        path = source_path(args.archive_root, model, field, month, args.aws_profile)
        old = read(path, args.aws_profile)
        gaps = wanted.keys() - coverage(old, model, field, wanted)
        print(f"{path}: {len(gaps)}/{len(wanted)} grids missing or incomplete")
        args.report.gaps.update((path, key) for key in gaps)
        args.report.remaining.update((path, key) for key in gaps)
        days = defaultdict(lambda: defaultdict(list))
        for init, lead, member in sorted(gaps):
            days[init.normalize()][member].append(wanted[init, lead, member])
            if args.verbose:
                print(f"  {init:%Y-%m-%d %HZ} {member or 'control'} F{lead:03d}")
        if not args.apply:
            continue
        if not days:
            print("Already complete. No downloads or writes needed.")
            continue
        wrote = False
        for number, (day, groups) in enumerate(sorted(days.items()), 1):
            print(f"Repair day {number}/{len(days)} | {day:%Y-%m-%d} | {model} {field}", flush=True)
            if arch is None:
                arch = ModelArchiver(cfg, start=day.strftime("%Y%m%d%H%M"), wxelement=element)
            fresh = arch.process_files(dict(groups) if model == "rrfsens" else groups[None])
            args.report.extracted += len(fresh)
            print(f"Extracted {len(fresh):,} station forecasts", flush=True)
            if not fresh.empty:
                before = len(old)
                old, changed = merge_source(old, fresh, model, field)
                print(f"Writing {path}", flush=True)
                write_parquet(old, path, args.aws_profile)
                args.report.saved(path, before, len(old), changed)
                wrote = True
        # Verify the actual monthly object once, even with multiple daily checkpoints.
        if wrote:
            expected_rows = len(old)
            del old
            saved = read(path, args.aws_profile)
            if len(saved) != expected_rows:
                raise IOError(f"Read-back failed for {path}: expected {expected_rows:,} rows, got {len(saved):,}")
            remaining = wanted.keys() - coverage(saved, model, field, wanted)
            del saved
            print(f"Post-write validation | {len(wanted)-len(remaining)}/{len(wanted)} grids complete"
                  f" | recovered {len(gaps-remaining)} | unresolved {len(remaining)}", flush=True)
        else:
            remaining = gaps
            print("No rows saved. All requested repairs remain unresolved.")
        args.report.remaining.difference_update((path, key) for key in gaps-remaining)
        args.report.remaining.update((path, key) for key in remaining)
        if remaining:
            for init, lead, member in sorted(remaining):
                print(f"ERROR: {model} {field} {init:%Y-%m-%d %HZ} {member or 'control'} F{lead:03d}")


def refs_dependencies(cases, field, region):
    """Source runs include the previous month when a 00Z cycle needs lagged members."""
    plans = defaultdict(set)
    for cycle, lead in cases:
        for model, limit in refs_limits(region).items():
            for lag in (0, 6):
                hour = lead + lag
                if hour > limit:
                    continue
                init = cycle - pd.Timedelta(hours=lag)
                hours = [hour]
                if field in ACCUM and hour > 6:
                    hours.append(hour-6)
                for member in (cfg.RRFS_MEMBERS if model == "rrfsens" else [None]):
                    plans[model].update((init, h, member) for h in hours)
    return plans


def refs_gaps(frame, field, cycles, requested):
    missing = set(requested)
    if frame.empty:
        return missing, frame
    init = pd.to_datetime(frame.ensemble_init_time, utc=True).dt.tz_localize(None)
    selected = frame.loc[init.isin(cycles)].copy()
    selected["ensemble_init_time"] = init[init.isin(cycles)].to_numpy()
    selected["valid_time"] = pd.to_datetime(selected.valid_time, utc=True)
    sizes = selected.groupby("ensemble_init_time").station_id.nunique()
    for key, group in selected.groupby(["ensemble_init_time", "ensemble_forecast_hour"]):
        if key not in requested:
            continue
        endpoint = key[0].tz_localize("UTC") + pd.Timedelta(hours=int(key[1]))
        good = group[group.valid_time.eq(endpoint) & group.complete.eq(True)]
        counts = good.groupby("value_column").station_id.nunique()
        if all(counts.get(col, 0) == sizes[key[0]] for col in VALUES[field]):
            missing.discard(key)
    return missing, selected


def repair_refs(args, field, cycles):
    leads = args.leads or range(3, 61, 3)
    cases = {(t, h) for t in cycles for h in leads if field not in ACCUM or h >= 6}
    if not cases:
        raise ValueError("No eligible REFS leads")
    # run() passes only the selected ensemble month, even across lag boundaries.
    path = f"{args.output_root}/{field}/{min(cycles):%Y_%m}_archive.parquet"
    old = read(path, args.aws_profile)
    before = len(old)
    requested = set(cases)
    cases, previous = refs_gaps(old, field, cycles, requested)
    del old
    args.report.refs_missing += len(cases)
    args.report.refs_left += len(cases)
    print(f"REFS {field}: {len(cases)} missing or incomplete cases")
    if not cases:
        return 0
    element = "Wind" if field == "wind" else field
    for model, required in refs_dependencies(cases, field, args.region).items():
        plan = schedule(model, element, {k[0] for k in required}, None, None)
        repair(args, model, element, {k: plan[k] for k in required})
    if args.apply:
        print(f"Processing {len(cases):,} REFS cases for {path}", flush=True)
        process_range(min(cycles), max(cycles)+pd.Timedelta(hours=6),
                      archive_root=args.archive_root, output_root=args.output_root, elements=[field],
                      cases={(t.tz_localize("UTC"), h) for t, h in cases}, recover=True,
                      threshold_config=args.threshold_config, aws_profile=args.aws_profile,
                      region=args.region, require_complete=not args.allow_incomplete,
                      report_partial=True)
        saved = read(path, args.aws_profile)
        left, current = refs_gaps(saved, field, cycles, requested)
        changed = changed_rows(previous, current, ["station_id", "ensemble_init_time",
                                                   "valid_time", "value_column"])
        args.report.saved(path, before, len(saved), changed, derived=True)
        args.report.refs_left += len(left)-len(cases)
        print(f"REFS post-write validation | {len(requested)-len(left)}/{len(requested)} cases complete"
              f" | recovered {len(cases-left)} | unresolved {len(left)}")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--model", choices=(*SOURCES, "refs"), required=True)
    parser.add_argument("--element", required=True, type=str.lower)
    parser.add_argument("--start", required=True, help="First UTC day, YYYY-MM-DD")
    parser.add_argument("--end", help="Last UTC day, inclusive. Defaults to start")
    parser.add_argument("--cycles", nargs="+", type=int, help="UTC initialization hours")
    parser.add_argument("--leads", nargs="+", type=int, help="Forecast hours")
    parser.add_argument("--members", nargs="+", choices=cfg.RRFS_MEMBERS)
    parser.add_argument("--archive-root", help="Model directory or S3 prefix")
    parser.add_argument("--output-root", help="Derived REFS directory or S3 prefix")
    parser.add_argument("--region", choices=["alaska","ak","hawaii","hi"], default="alaska")
    parser.add_argument("--aws-profile")
    parser.add_argument("--threshold-config")
    parser.add_argument("--allow-incomplete", action="store_true")
    parser.add_argument("--apply", action="store_true", help="Download gaps and update monthly archives")
    parser.add_argument("--verbose", action="store_true")
    args = parser.parse_args(argv)
    args.region = normalize_region(args.region)
    cfg.configure_region(args.region)
    model, field = args.model, args.element
    element = {"wind":"Wind", "gust":"Gust"}.get(field,field)
    if model != "refs" and (args.output_root or args.threshold_config or args.allow_incomplete):
        parser.error("Derived output and threshold options require --model refs")
    if args.members and model != "rrfsens":
        parser.error("--members requires rrfsens")
    if model == "refs":
        if field not in VALUES or (args.region == "hawaii" and field.startswith("snow")):
            parser.error("Unsupported REFS element for region")
        if args.leads and not set(args.leads) <= set(range(6 if field in ACCUM else 3,61,3)):
            parser.error("Unsupported REFS lead")
        hours = [0,6,12,18]
    else:
        if element not in cfg.AVAILABLE_FIELDS.get(model, []) or (model=="nbm" and field=="rh"):
            parser.error("Unsupported model/element/region")
        hours = cfg.NBM_START_HOURS.get(source_model(model, element), [0,6,12,18])
    if args.cycles and not set(args.cycles) <= set(hours):
        parser.error(f"Choose UTC cycles from {hours}")
    args.archive_root = region_root(args.archive_root, args.region, "model").rstrip("/")
    args.output_root = region_root(args.output_root, args.region, "derived/refs").rstrip("/")
    if not args.archive_root or not args.output_root or args.archive_root == args.output_root:
        parser.error("Use separate, nonempty source and derived archive roots")
    start, end = (pd.Timestamp(s) for s in (args.start, args.end or args.start))
    if start > end or any(t.tz is not None or t != t.normalize() for t in (start,end)):
        parser.error("Use ordered UTC dates without a time")
    if not args.apply:
        print("DRY RUN. No forecast downloads or archive writes. Use --apply to repair.")
    with writer_lock(args):
        return run(args, start, end, hours, element)


@contextmanager
def writer_lock(args):
    """Coordinate with cron on the same POSIX host, including on exceptions."""
    if not args.apply or os.name != "posix":
        yield
        return
    import fcntl
    default = Path(__file__).resolve().parent / ("hawaii/logs" if args.region == "hawaii" else "logs")
    logs = Path(os.getenv("LOG_DIR", default))
    logs.mkdir(parents=True, exist_ok=True)
    with (logs / "daily_archives.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise SystemExit("Another daily archive or backfill job is running")
        yield


def run(args, start, end, hours, element):
    model, field = args.model, args.element
    args.report = Report()
    started = time.monotonic()
    months = pd.period_range(start, end, freq="M")
    for number, month in enumerate(months, 1):
        month_start = time.monotonic()
        print(f"Month {number}/{len(months)} | {month} | {model} {field}", flush=True)
        days = pd.date_range(max(start, month.start_time), min(end, month.end_time.normalize()))
        cycles = {d+pd.Timedelta(hours=h) for d in days for h in (args.cycles or hours)}
        if model == "refs":
            repair_refs(args, field, cycles)
        else:
            leads = set(args.leads or [])
            if model in ("rrfs","rrfsens","hrrr") and field in ACCUM:
                leads.update(h-6 for h in args.leads or [] if h > 6)
            plan = schedule(model, element, cycles, leads, args.members)
            if not plan or (args.leads and set(args.leads) - {k[1] for k in plan}):
                raise SystemExit("Requested lead is unavailable for selected cycles")
            repair(args, model, element, plan)
        now = time.monotonic()
        remaining = len(months)-number
        eta = (now-started)*remaining/number
        print(f"Processed {number}/{len(months)} months | {remaining} remaining | "
              f"month {duration(now-month_start)} | elapsed {duration(now-started)} | "
              f"estimated time left {duration(eta)}", flush=True)
    args.report.summary(args)
    status = int(bool(args.apply and (args.report.remaining or args.report.refs_left)))
    print(f"Total elapsed {duration(time.monotonic()-started)}", flush=True)
    return status


if __name__ == "__main__":
    raise SystemExit(main())
