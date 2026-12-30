#!/bin/bash
# Makes template_curves.gdb.zip: a tiny file geodatabase with true circular arcs, template's
# curved input (recipe.yml: template_curves, load_engine: curves). Two layers, EPSG:2263:
#
#   curve_lines     4 features, 3 curved, 4 arcs: a quarter circle (CircularString), a line
#                   with a half-circle bend (CompoundCurve), an S of two arcs (one
#                   CircularString of 5 points), and a straight line
#   curve_polygons  3 features, 2 curved, 3 arcs: a lot with one arc edge (CurvePolygon of a
#                   CompoundCurve), a full circle (two arcs, as the FileGDB stores it), and a
#                   square
#
# The stack seeds it as a raw archive (apps/stack/README.md, Seed data), and dcpy-lifecycle's
# tests read it (python/lifecycle/test/builds/test_template_curves.py). Needs ogr2ogr (GDAL
# 3.6+, for curves in OpenFileGDB) and zip. The data is the same each run; the bytes aren't
# (the gdb's system tables record when they were written). Run from anywhere:
#
#   products/template/tests/test_data/curves/make_template_curves_gdb.sh
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
out="${here}/template_curves.gdb.zip"
tmp="$(mktemp -d)"
trap 'rm -rf "${tmp}"' EXIT

# Arcs are 3 points: start, any point on the arc, end. Coordinates are in Manhattan.
cat > "${tmp}/curve_lines.csv" <<'CSV'
id,name,wkt
1,Arc Way,"CIRCULARSTRING(987000 200000,987029.2893218813 200070.71067811865,987100 200100)"
2,Bend Street,"COMPOUNDCURVE((987200 200000,987300 200000),CIRCULARSTRING(987300 200000,987350 200050,987300 200100),(987300 200100,987200 200100))"
3,S Curve,"CIRCULARSTRING(987400 200000,987450 200050,987400 200100,987350 200150,987400 200200)"
4,Straight Avenue,"LINESTRING(987500 200000,987600 200100)"
CSV
cat > "${tmp}/curve_polygons.csv" <<'CSV'
id,name,wkt
1,Rounded Lot,"CURVEPOLYGON(COMPOUNDCURVE((988000 200000,988200 200000),CIRCULARSTRING(988200 200000,988300 200100,988200 200200),(988200 200200,988000 200200,988000 200000)))"
2,Circle Plaza,"CURVEPOLYGON(CIRCULARSTRING(988400 200100,988600 200100,988400 200100))"
3,Square Lot,"POLYGON((988700 200000,988800 200000,988800 200100,988700 200100,988700 200000))"
CSV

gdb="${tmp}/template_curves.gdb"
# One xy grid for both layers, fine enough that the coordinates above stay as written.
grid=(-lco XORIGIN=0 -lco YORIGIN=0 -lco XYSCALE=10000 -lco XYTOLERANCE=0.001)
csv=(-oo GEOM_POSSIBLE_NAMES=wkt -oo KEEP_GEOM_COLUMNS=NO -oo AUTODETECT_TYPE=YES)
ogr2ogr -f OpenFileGDB "${gdb}" "${tmp}/curve_lines.csv" "${csv[@]}" "${grid[@]}" \
    -a_srs EPSG:2263 -nln curve_lines -nlt MULTICURVE
ogr2ogr -f OpenFileGDB -update "${gdb}" "${tmp}/curve_polygons.csv" "${csv[@]}" "${grid[@]}" \
    -a_srs EPSG:2263 -nln curve_polygons -nlt MULTISURFACE

rm -f "${out}"
(cd "${tmp}" && zip -qrX "${out}" template_curves.gdb)
echo "wrote ${out}"
