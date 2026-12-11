"""Reusable station indices for the decoded URMA grid, on disk and in memory."""
from collections import OrderedDict
import json
import os
from pathlib import Path
import tempfile

import numpy as np
from scipy.spatial import cKDTree

# Preserve the legacy nearest-cell metric and flattened-index tie breaking.
POLICY = 'chebyshev-degrees-v1'
_MEMORY = OrderedDict()


def station_indices(lats, lons, grid_id, stations, cache_dir):
    """Return flat indices in station order; changed coordinates/grid miss cache.

    No variable, date, or current station status enters the key. The station
    inventory is freshly discovered separately using observation regional bounds.
    """
    path = Path(cache_dir)/f'{POLICY}-{grid_id.hex()}.json'
    key = str(path.resolve())
    if key not in _MEMORY:
        entries = {}
        try:
            saved = json.loads(path.read_text())
            if saved.get('policy') == POLICY and saved.get('grid') == grid_id.hex():
                entries = saved.get('indices', {})
                if not isinstance(entries, dict):
                    entries = {}
        except (OSError, ValueError, AttributeError):
            pass
        _MEMORY[key] = entries
        while len(_MEMORY) > 4:
            _MEMORY.popitem(last=False)
    entries = _MEMORY[key]
    _MEMORY.move_to_end(key)
    lat = np.asarray(lats, dtype=float).ravel()
    lon = np.asarray(lons, dtype=float).ravel()
    keys, points = [], []
    for row in stations.itertuples(index=False):
        point = float(row.latitude), (float(row.longitude)+180) % 360-180
        if not np.isfinite(point).all():
            raise ValueError(f'URMA station {row.stid} has invalid coordinates')
        keys.append(json.dumps([str(row.stid), *[v.hex() for v in point]]))
        points.append(point)
    missing = sorted(set(i for i,k in enumerate(keys) if
        not isinstance(entries.get(k), int) or isinstance(entries.get(k), bool)
        or not 0 <= entries[k] < lat.size))
    if missing:
        valid = np.flatnonzero(np.isfinite(lat) & np.isfinite(lon))
        if not len(valid):
            raise ValueError('URMA grid has no finite coordinates')
        # One tree replaces a whole-grid scan for every station. p=inf exactly
        # matches max(abs(latitude error), abs(longitude error)) used previously.
        tree = cKDTree(np.column_stack((lat[valid], lon[valid])))
        candidates = np.asarray(points)[missing]
        distances, nearest = tree.query(candidates, k=min(2,len(valid)), p=np.inf)
        if len(valid) == 1:
            distances = np.column_stack((distances, np.full(len(missing), np.inf)))
            nearest = np.column_stack((nearest, nearest))
        for position, point, distance, neighbors in zip(missing, candidates, distances, nearest):
            flat = int(valid[neighbors[0]])
            if distance[0] == distance[1]:
                tied = valid[tree.query_ball_point(point, np.nextafter(distance[0], np.inf), p=np.inf)]
                errors = np.maximum(np.abs(lat[tied]-point[0]), np.abs(lon[tied]-point[1]))
                flat = int(np.min(tied[errors == errors.min()]))
            entries[keys[position]] = flat
        path.parent.mkdir(parents=True, exist_ok=True)
        temporary = None
        try:
            with tempfile.NamedTemporaryFile(mode='w', dir=path.parent, suffix='.tmp', delete=False) as output:
                temporary = output.name
                json.dump(dict(policy=POLICY, grid=grid_id.hex(), indices=entries), output)
            os.replace(temporary, path)
        finally:
            if temporary and Path(temporary).exists():
                Path(temporary).unlink()
        print(f'URMA grid cache: computed {len(missing)} station indices; stored {path}')
    else:
        print(f'URMA grid cache: reused {len(keys)} station indices')
    return np.array([entries[k] for k in keys], dtype=np.intp)
