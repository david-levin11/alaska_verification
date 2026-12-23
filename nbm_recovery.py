"""Recover incomplete NBM, HRRR and RRFS leads within one UTC archive day."""
import time
from collections import defaultdict
import re

import pandas as pd


def lead_key(url):
    # Use the source date directory and filename cycle, including member paths.
    match = re.search(r"/(?:blend|rrfsens|rrfs|hrrr)\.(\d{8})/.*?\.t(\d{2})z\.", url)
    lead = re.search(r"(?:\.f|wrfsfcf)(\d{2,3})\.", url.rsplit("/", 1)[-1])
    if not match or not lead:
        raise ValueError(f"Unrecognized model URL: {url}")
    init = pd.to_datetime("".join(match.groups()), format="%Y%m%d%H")
    return init, int(lead[1])


def describe(keys):
    groups = defaultdict(list)
    for init, hour in sorted(keys):
        groups[init].append(f"F{hour:03d}")
    return "; ".join(f"{init:%Y-%m-%d %HZ} {','.join(hours)}" for init, hours in groups.items())


def recover_leads(urls, extract, model, element, stations):
    """Keep complete leads once. Retry only missing or incomplete cycles/leads."""
    pending = {lead_key(url): url for url in urls}
    if not pending:
        return pd.DataFrame(), 0
    total = len(pending)
    frames = []
    label = f"{model} {element}"
    delays = (0, 2, 4, 8)
    for attempt, delay in enumerate(delays):
        if delay:
            print(f"WARNING: {label} retry {attempt}/3 in {delay}s: {describe(pending)}", flush=True)
            time.sleep(delay)
        batch = extract(list(pending.values()))
        if not batch.empty:
            for (init, lead), rows in batch.groupby(["init_time", "forecast_hour"]):
                key = (pd.Timestamp(init), lead)
                if key not in pending:
                    print(f"WARNING: {label} ignoring unexpected {init} F{lead}")
                    continue
                ids = rows.station_id
                if (ids.isna().any() or ids.duplicated().any()
                        or (stations is not None and set(ids) != stations)
                        or not rows.valid_time.eq(init + pd.Timedelta(hours=int(lead))).all()):
                    print(f"WARNING: {label} incomplete station set or invalid times: {describe([key])}")
                    continue
                frames.append(rows)
                del pending[key]
        if not pending:
            break
    print(f"Model coverage: {label} {total-len(pending)}/{total} leads, {attempt} retry rounds")
    if pending:
        print(f"ERROR: {label} unresolved after 3 retries: {describe(pending)}", flush=True)
    return (pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()), len(pending)
