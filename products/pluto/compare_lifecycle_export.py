"""Compare a package of recipe-lifecycle-export.yml with 06_export.sh's files of the same
build (e.g. a draft's build/ folder), file by file:

- zips: member names, in order (an FGDB's in any order: zip -r's is the filesystem's)
- csvs: bytes; else row count, header, and the rows only one side has
- shapefiles and FGDB layers: feature count, fields (name, type, width, NOT NULL),
  attribute values column by column, geometry (WKB bytes equal, else equal within
  --tolerance in the CRS's units), CRS

    python compare_lifecycle_export.py <06_export.sh output> <package dir> [--tolerance 1e-6]

Streams both sides a batch at a time, in file order (both read the same tables in the same
order); a value or geometry that differs is reported with its row number and a sample.
"""

from __future__ import annotations

import argparse
import zipfile
from collections import Counter
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import shapely
from pyogrio import list_layers, read_info
from pyogrio.raw import open_arrow

# 06_export.sh's file -> where the package section writes it
FILES = {
    "mappluto_gdb.gdb/mappluto_gdb.gdb.zip": "pluto/dataset_files/mappluto_gdb.gdb.zip",
    "mappluto_unclipped_gdb.gdb/mappluto_unclipped_gdb.gdb.zip": "pluto/dataset_files/mappluto_unclipped_gdb.gdb.zip",
    "mappluto/mappluto.shp.zip": "pluto/dataset_files/mappluto.shp.zip",
    "mappluto_unclipped/mappluto_unclipped.shp.zip": "pluto/dataset_files/mappluto_unclipped.shp.zip",
    "pluto/pluto.zip": "pluto/dataset_files/pluto.zip",
    "version.txt": "pluto/dataset_files/version.txt",
    "pluto_changes.zip": "change_file/dataset_files/pluto_changes.zip",
    "dof/pluto.csv": "dof/dataset_files/pluto.csv",
    "dof/version.txt": "dof/dataset_files/version.txt",
    **{
        f"qaqc/{name}.csv": f"qaqc/dataset_files/{name}.csv"
        for name in (
            "qaqc_aggregate",
            "qaqc_expected",
            "qaqc_mismatch",
            "qaqc_null",
            "qaqc_outlier",
            "qaqc_bbl_diffs",
        )
    },
}

SAMPLES = 3
KEY = "BBL"  # what aligns the rows of a layer read in another order


def report(label: str, problems: list[str]) -> bool:
    print(f"{'OK  ' if not problems else 'DIFF'} {label}")
    for p in problems:
        print(f"       {p}")
    return not problems


def compare_bytes(before: bytes, after: bytes) -> list[str]:
    return [] if before == after else [f"bytes differ ({len(before)} vs {len(after)})"]


def compare_csv(before: bytes, after: bytes) -> list[str]:
    if before == after:
        return []
    b_lines, a_lines = before.splitlines(), after.splitlines()
    problems = [f"bytes differ; {len(b_lines)} vs {len(a_lines)} lines"]
    if b_lines[:1] != a_lines[:1]:
        problems.append(f"header: {b_lines[:1]} vs {a_lines[:1]}")
    only_before = Counter(b_lines) - Counter(a_lines)
    only_after = Counter(a_lines) - Counter(b_lines)
    if not only_before and not only_after:
        problems.append("same lines, in another order")
        return problems
    problems.append(
        f"{sum(only_before.values())} lines only before, "
        f"{sum(only_after.values())} only after"
    )
    for line in list(only_before)[:SAMPLES]:
        problems.append(f"  before: {line.decode(errors='replace')[:200]}")
    for line in list(only_after)[:SAMPLES]:
        problems.append(f"  after:  {line.decode(errors='replace')[:200]}")
    return problems


def dbf_fields(dbf: bytes) -> list[tuple[str, str, int, int]]:
    """(name, type, width, decimals) of each DBF field."""
    fields = []
    for offset in range(32, int.from_bytes(dbf[8:10], "little") - 1, 32):
        d = dbf[offset : offset + 32]
        if d[0] == 0x0D:
            break
        name = d[:11].split(b"\x00")[0].decode("ascii")
        fields.append((name, chr(d[11]), d[16], d[17]))
    return fields


def arrow_fields(path: str, layer: str) -> list[tuple[str, str, bool, str | None]]:
    """(name, type, nullable, width) of a layer's fields, as GDAL reads them."""
    with open_arrow(path, layer=layer, use_pyarrow=True) as (meta, reader):
        geom = meta["geometry_name"] or "wkb_geometry"
        return [
            (
                f.name,
                str(f.type),
                f.nullable,
                (f.metadata or {}).get(b"GDAL:OGR:width", b"").decode() or None,
            )
            for f in reader.schema
            if f.name not in (geom, "OBJECTID")
        ]


def _batches(path: str, layer: str, ranges=((0, 0),)):
    """The layer's rows in batches: each (skip, count) range in turn (count 0: the rest)."""
    for skip, count in ranges:
        with open_arrow(
            path,
            layer=layer,
            use_pyarrow=True,
            batch_size=20_000,
            return_fids=False,
            skip_features=skip,
        ) as (meta, reader):
            left = count or None
            for batch in reader:
                if left is not None:
                    if left <= 0:
                        break
                    batch = batch.slice(0, left)
                    left -= len(batch)
                geom = meta["geometry_name"] or "wkb_geometry"
                yield (geom if geom in batch.schema.names else None), batch


def rotation(before: str, after: str, layer_b: str, layer_a: str, key: str):
    """Where the after file's rows start in the before file's order, when they're the same
    rows in the same cyclic order (an unordered scan that started mid-table): 0 when
    they're in the same order, None when they aren't a rotation."""
    from pyogrio.raw import read_arrow

    def keys(path, layer):
        _, table = read_arrow(path, layer=layer, columns=[key], read_geometry=False)
        return table[key].cast(pa.string()).to_pylist()

    kb, ka = keys(before, layer_b), keys(after, layer_a)
    if kb == ka:
        return 0
    if len(kb) != len(ka) or not kb or kb[0] not in ka:
        return None
    i = ka.index(kb[0])
    return i if ka[i:] + ka[:i] == kb else None


def compare_values(
    before: str, after: str, layer_b: str, layer_a: str, tolerance, offset: int = 0
):
    """Attribute values and geometry, batch by batch in file order (the after file's from
    row ``offset``, then from its start)."""
    problems: list[str] = []
    differing: Counter[str] = Counter()
    samples: dict[str, str] = {}
    geom_exact = geom_tolerant = geom_differ = 0
    geom_samples: list[str] = []
    rows = 0
    pending_b: list[pa.RecordBatch] = []
    pending_a: list[pa.RecordBatch] = []
    it_b = _batches(before, layer_b)
    it_a = _batches(after, layer_a, ((offset, 0), (0, offset)) if offset else ((0, 0),))

    def take(it, pending, n):
        """n rows (or fewer at the end), as one table."""
        have = sum(len(b) for b in pending)
        geom = None
        while have < n:
            try:
                geom, batch = next(it)
            except StopIteration:
                break
            pending.append(batch)
            have += len(batch)
        if not pending:
            return None, None
        table = pa.Table.from_batches(pending)
        head, rest = table.slice(0, n), table.slice(n)
        pending.clear()
        if len(rest):
            pending.extend(rest.to_batches())
        return geom, head

    geom_b = geom_a = None
    while True:
        g_b, t_b = take(it_b, pending_b, 20_000)
        g_a, t_a = take(it_a, pending_a, 20_000)
        geom_b, geom_a = g_b or geom_b, g_a or geom_a
        if t_b is None or t_a is None:
            if (t_b is None) != (t_a is None):
                problems.append("row counts differ")
            break
        n = min(len(t_b), len(t_a))
        t_b, t_a = t_b.slice(0, n), t_a.slice(0, n)
        for name in t_b.column_names:
            if name in (geom_b, geom_a) or name not in t_a.column_names:
                continue
            b, a = t_b[name], t_a[name]
            if b.type != a.type:
                try:
                    a = a.cast(b.type)
                except (pa.ArrowInvalid, pa.ArrowNotImplementedError):
                    b, a = b.cast(pa.string()), a.cast(pa.string())
            same = pc.fill_null(pc.equal(b, a), False)
            both_null = pc.and_(pc.is_null(b), pc.is_null(a))
            bad = pc.invert(pc.or_(same, both_null))
            count = pc.sum(bad).as_py() or 0
            if count:
                differing[name] += count
                if name not in samples:
                    i = pc.index(bad, True).as_py()
                    samples[name] = (
                        f"row {rows + i}: {b[i].as_py()!r} vs {a[i].as_py()!r}"
                    )
        if geom_b and geom_a:
            wb = t_b[geom_b].to_pylist()
            wa = t_a[geom_a].to_pylist()
            for i, (x, y) in enumerate(zip(wb, wa)):
                if x == y:
                    geom_exact += 1
                    continue
                gx = shapely.from_wkb(x) if x else None
                gy = shapely.from_wkb(y) if y else None
                if (
                    gx is not None
                    and gy is not None
                    and (
                        gx.equals_exact(gy, tolerance)
                        or gx.normalize().equals_exact(gy.normalize(), tolerance)
                    )
                ):
                    geom_tolerant += 1
                else:
                    geom_differ += 1
                    if len(geom_samples) < SAMPLES:
                        d = (
                            gx.hausdorff_distance(gy)
                            if gx is not None and gy is not None
                            else None
                        )
                        geom_samples.append(f"row {rows + i}: hausdorff {d}")
        rows += n
    for name, count in differing.items():
        problems.append(f"{name}: {count} values differ, e.g. {samples[name]}")
    if geom_b and geom_a:
        line = (
            f"geometry: {geom_exact} WKB-identical, {geom_tolerant} equal within "
            f"{tolerance}, {geom_differ} differ"
        )
        if geom_differ:
            problems.append(line)
            problems.extend(f"  {s}" for s in geom_samples)
        else:
            print(f"       {line}")
    print(f"       {rows} rows compared")
    return problems


def compare_layer(before: str, after: str, layer_b: str, layer_a: str, tolerance):
    problems = []
    info_b, info_a = read_info(before, layer=layer_b), read_info(after, layer=layer_a)
    for key in ("features", "geometry_type"):
        if info_b[key] != info_a[key]:
            problems.append(f"{key}: {info_b[key]} vs {info_a[key]}")
    if (info_b["crs"] or "") != (info_a["crs"] or ""):
        problems.append(f"crs: {info_b['crs']} vs {info_a['crs']}")
    offset = 0
    names = read_info(before, layer=layer_b)["fields"]
    if KEY in names and info_b["features"] == info_a["features"]:
        offset = rotation(before, after, layer_b, layer_a, KEY)
        if offset is None:
            problems.append(f"rows in another order (by {KEY})")
            offset = 0
        elif offset:
            print(
                f"       same rows in the same cyclic order, starting at row {offset} "
                "(an unordered scan that began mid-table)"
            )
    problems += compare_values(before, after, layer_b, layer_a, tolerance, offset)
    return problems


def compare_zip(name: str, before: Path, after: Path, tolerance) -> bool:
    ok = True
    with zipfile.ZipFile(before) as zb, zipfile.ZipFile(after) as za:
        members_b, members_a = zb.namelist(), za.namelist()
        problems = []
        if sorted(members_b) != sorted(members_a):
            problems.append(
                f"members only before: {sorted(set(members_b) - set(members_a))}"
            )
            problems.append(
                f"members only after: {sorted(set(members_a) - set(members_b))}"
            )
        elif members_b != members_a and not name.endswith(".gdb.zip"):
            problems.append(f"member order: {members_b} vs {members_a}")
        ok &= report(f"{name}: zip members", problems)
        if name.endswith(".gdb.zip") or name.endswith(".shp.zip"):
            return compare_spatial(name, before, after, zb, za, tolerance) and ok
        for member in members_b:
            if member not in members_a:
                continue
            b, a = zb.read(member), za.read(member)
            compare = compare_csv if member.endswith(".csv") else compare_bytes
            ok &= report(f"{name}/{member}", compare(b, a))
    return ok


def compare_spatial(name, before: Path, after: Path, zb, za, tolerance) -> bool:
    ok = True
    if name.endswith(".shp.zip"):
        stem = name.removesuffix(".shp.zip")
        dbf_b = zb.read(f"{stem}.dbf")
        dbf_a = za.read(f"{stem}.dbf")
        fields_b, fields_a = dbf_fields(dbf_b), dbf_fields(dbf_a)
        problems = [f"{fb} vs {fa}" for fb, fa in zip(fields_b, fields_a) if fb != fa]
        if len(fields_b) != len(fields_a):
            problems.append(f"{len(fields_b)} vs {len(fields_a)} fields")
        # language driver ID (byte 29): the DBF's declared code page
        if dbf_b[29] != dbf_a[29]:
            problems.append(f"DBF language driver ID {dbf_b[29]} vs {dbf_a[29]}")
        ok &= report(f"{name}: dbf fields (name, type, width, decimals)", problems)
        for part in (".prj",):
            ok &= report(
                f"{name}: {stem}{part}",
                compare_bytes(zb.read(f"{stem}{part}"), za.read(f"{stem}{part}")),
            )
        paths = (f"/vsizip/{before}/{stem}.shp", f"/vsizip/{after}/{stem}.shp")
        ok &= report(f"{name}: values", compare_layer(*paths, stem, stem, tolerance))
        return ok
    gdb = name.removesuffix(".zip")
    paths = (f"/vsizip/{before}/{gdb}", f"/vsizip/{after}/{gdb}")
    layers_b = [str(r[0]) for r in list_layers(paths[0])]
    layers_a = [str(r[0]) for r in list_layers(paths[1])]
    ok &= report(
        f"{name}: layers",
        [] if layers_b == layers_a else [f"{layers_b} vs {layers_a}"],
    )
    for layer in layers_b:
        if layer not in layers_a:
            continue
        fields_b, fields_a = (
            arrow_fields(paths[0], layer),
            arrow_fields(paths[1], layer),
        )
        problems = [f"{fb} vs {fa}" for fb, fa in zip(fields_b, fields_a) if fb != fa]
        if len(fields_b) != len(fields_a):
            problems.append(f"{len(fields_b)} vs {len(fields_a)} fields")
        ok &= report(f"{name}/{layer}: fields (name, type, nullable, width)", problems)
        ok &= report(
            f"{name}/{layer}: values", compare_layer(*paths, layer, layer, tolerance)
        )
    return ok


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("before", type=Path, help="06_export.sh's output folder")
    parser.add_argument("after", type=Path, help="the package dir (package/)")
    parser.add_argument("--tolerance", type=float, default=1e-6)
    parser.add_argument("--only", help="compare only files whose name contains this")
    args = parser.parse_args()
    ok = True
    for before_name, after_name in FILES.items():
        if args.only and args.only not in before_name:
            continue
        before, after = args.before / before_name, args.after / after_name
        if not after.exists() or not before.exists():
            ok &= report(
                before_name, [f"missing: {before if not before.exists() else after}"]
            )
            continue
        if before.suffix == ".zip":
            ok &= compare_zip(before.name, before, after, args.tolerance)
        elif before.suffix == ".csv":
            ok &= report(
                before_name, compare_csv(before.read_bytes(), after.read_bytes())
            )
        else:
            ok &= report(
                before_name, compare_bytes(before.read_bytes(), after.read_bytes())
            )
    print("\nAll the same" if ok else "\nDifferences above")


if __name__ == "__main__":
    main()
