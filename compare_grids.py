"""Compare two full, unpacked forecast-system grids using NumPy and netCDF4.

python compare_grids.py exp.nc nbm.nc.gz --list
python compare_grids.py exp.nc nbm.nc.gz --var T_SFC --index 5
python compare_grids.py exp.nc nbm.nc.gz --var MaxT_SFC --index 1 --csv changes.csv

Indices are zero-based. B defaults to the same variable and exact UTC window
as A. Exit codes: 0 match/list, 1 differences, 2 invalid or incomparable.
"""
import argparse
import csv
import gzip
import shutil
import tempfile
from contextlib import ExitStack
from datetime import datetime, timezone

import numpy as np
from netCDF4 import Dataset


def open_export(stack, path):
    if path.lower().endswith(".gz"):
        tmp = stack.enter_context(tempfile.TemporaryDirectory())
        with gzip.open(path, "rb") as src, open(tmp + "/grid.nc", "wb") as dst:
            shutil.copyfileobj(src, dst)
        path = tmp + "/grid.nc"
    ds = stack.enter_context(Dataset(path, "r"))
    ds.set_auto_maskandscale(False)
    return ds


def periods(ds, name):
    v = ds.variables[name]
    dims = ds["latitude"].dimensions
    if len(dims) != 2 or len(v.dimensions) != 3 or not set(dims) <= set(v.dimensions):
        raise ValueError(f"{name} requires a time dimension and two grid dimensions")
    axis = next(i for i, d in enumerate(v.dimensions) if d not in dims)
    times = np.asarray(v.validTimes)
    if times.shape != (2 * v.shape[axis],) or times.dtype.kind not in 'iuf' or not np.isfinite(times).all():
        raise ValueError(f"Invalid validTimes on {name}")
    pairs = times.reshape(-1, 2).tolist()
    if any(b <= a for a, b in pairs) or len(set(map(tuple, pairs))) != len(pairs):
        raise ValueError(f"Invalid or duplicate periods on {name}")
    return axis, pairs


def window(pair):
    return " to ".join(datetime.fromtimestamp(t, timezone.utc).isoformat().replace("+00:00", "Z")
                       for t in pair)


def array(v, dims, key=Ellipsis, axis=None):
    if any(k in v.ncattrs() for k in ("scale_factor", "add_offset", "dataMultiplier", "dataOffset")):
        raise ValueError(f"Packed variable {v.name} is unsupported")
    order = [d for i, d in enumerate(v.dimensions) if i != axis]
    raw = np.asarray(v[key])
    if raw.dtype.kind != "f" or len(order) != 2 or set(order) != set(dims):
        raise ValueError(f"Expected floating point grid for {v.name}")
    data = raw.transpose([order.index(d) for d in dims]).astype(float)
    if "_FillValue" not in v.ncattrs() and hasattr(v, "get_fill_value"):
        default = v.get_fill_value()
        if default is not None:
            data[data == default] = np.nan
    for attr in ("fillValue", "_FillValue", "missing_value"):
        for fill in np.atleast_1d(getattr(v, attr, [])):
            data[data == raw.dtype.type(fill)] = np.nan
    data[~np.isfinite(data)] = np.nan
    return data


def select(ds, name, index, target=None):
    v = ds.variables[name]
    axis, pairs = periods(ds, name)
    if index is None and target is not None:
        if target not in pairs:
            raise ValueError(f"No matching B window for {window(target)}. Check --list.")
        index = pairs.index(target)
    if index is None:
        if len(pairs) != 1:
            raise ValueError("Select an A grid with --index. See --list.")
        index = 0
    if not 0 <= index < len(pairs):
        raise ValueError(f"{name} index {index} outside 0..{len(pairs)-1}")
    if target is not None and pairs[index] != target:
        raise ValueError("Different validity periods. Check --list.")
    key = [slice(None)] * 3
    key[axis] = index
    unit = str(v.units).strip()
    if not unit:
        raise ValueError(f"Missing units on {name}")
    print(f"{name}[{index}] ({unit}) {window(pairs[index])}")
    return array(v, ds["latitude"].dimensions, tuple(key), axis), pairs[index], unit


def compare(a, b, lat, lon, args):
    va, vb = np.isfinite(a), np.isfinite(b)
    valid = va & vb
    n = int(valid.sum())
    print(f"Cells: {a.size:,}  Paired: {n:,}  Both missing: {(~va & ~vb).sum():,}")
    print(f"Missing only A: {(~va & vb).sum():,}  Missing only B: {(va & ~vb).sum():,}")
    if not n:
        raise ValueError("No paired valid cells")
    delta = a - b
    d = delta[valid]
    changed = valid & (delta != 0)
    mismatch = va ^ vb
    count = int(changed.sum())
    print(f"Unequal paired cells: {count:,}/{n:,} ({100*count/n:.6g}%)")
    print(f"A - B: mean={d.mean():.10g}  MAE={np.abs(d).mean():.10g}  "
          f"RMSE={np.sqrt(np.mean(d*d)):.10g}  min={d.min():.10g}  max={d.max():.10g}")
    if count:
        idx = np.unravel_index(np.nanargmax(np.abs(delta)), a.shape)
        print(f"Largest absolute difference at {lat[idx]:.7f}, {lon[idx]:.7f} "
              f"A={a[idx]} B={b[idx]} A-B={delta[idx]}")
    if args.csv:
        with open(args.csv, "x", newline="") as out:
            writer = csv.writer(out)
            writer.writerow(["row", "column", "latitude", "longitude", "A", "B", "A_minus_B"])
            for i, j in zip(*np.nonzero(changed | mismatch)):
                writer.writerow([i, j, lat[i,j], lon[i,j], a[i,j], b[i,j], delta[i,j]])
    exact = not count and not mismatch.any()
    print("IDENTICAL grid values and missing masks" if exact else "DIFFERENT grids")
    if args.atol:
        print(f"Paired differences exceeding {args.atol}: {(np.abs(d)>args.atol).sum():,}")
    return int(mismatch.any() or (np.abs(d) > args.atol).any())


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("file_a")
    p.add_argument("file_b", nargs="?")
    p.add_argument("--list", action="store_true", help="show variable names and UTC windows")
    p.add_argument("--var", help="variable in A and by default B")
    p.add_argument("--var-b", help="override the variable name in B")
    p.add_argument("--index", type=int, help="zero-based grid index in A")
    p.add_argument("--index-b", type=int, help="explicit B index, must match the A window")
    p.add_argument("--atol", type=float, default=0, help="absolute tolerance for exit status only")
    p.add_argument("--csv", help="new CSV of all exact differences and missing-mask changes")
    args = p.parse_args(argv)
    if not args.list and (not args.file_b or not args.var):
        p.error("Supply two files and --var, or use --list")
    if not np.isfinite(args.atol) or args.atol < 0:
        p.error("Use a finite nonnegative --atol")
    try:
        with ExitStack() as stack:
            datasets = []
            for label, path, name in (("A", args.file_a, args.var),
                                      ("B", args.file_b, args.var_b or args.var)):
                if not path:
                    continue
                ds = open_export(stack, path)
                print(f"{label}: {path}  startProcTime={getattr(ds, 'startProcTime', 'unknown')}")
                datasets.append(ds)
                if args.list:
                    names = [name] if name else [k for k,v in ds.variables.items()
                                                 if 'validTimes' in v.ncattrs() and v.ndim == 3]
                    if not names:
                        raise ValueError("No 3D variables with validTimes found")
                    for k in names:
                        print(k, getattr(ds[k], "units", "unknown"))
                        for i, pair in enumerate(periods(ds, k)[1]):
                            print(f"  [{i}] {window(pair)}")
            if args.list:
                return 0
            left, right = datasets
            coords = []
            for k in ("latitude", "longitude"):
                x, y = [array(ds[k], ds["latitude"].dimensions) for ds in datasets]
                if not np.isfinite(x).all() or not np.array_equal(x, y):
                    raise ValueError(f"Invalid or unequal {k} grids. No regridding performed.")
                coords.append(x)
            a, pair, unit = select(left, args.var, args.index)
            b, _, other = select(right, args.var_b or args.var, args.index_b, pair)
            if unit.lower() != other.lower():
                raise ValueError(f"Different units: {unit} and {other}")
            return compare(a, b, *coords, args)
    except (OSError, RuntimeError, ValueError, KeyError, IndexError, AttributeError, OverflowError) as exc:
        p.error(str(exc))


if __name__ == "__main__":
    raise SystemExit(main())
