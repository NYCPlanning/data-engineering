"""Export the product tables. Run after `dbt build`.

Writes to data/exports/:

- lot_ownership.gpkg, with a lot_owners layer of lot polygons and a lot_links layer of lines between linked lots
- lot_owners.csv and lot_links.csv, the same without geometry. lot_links joins to lots on bbl_a and bbl_b.

    python scripts/export.py
"""

import subprocess
from pathlib import Path

import duckdb

PROJECT_DIR = Path(__file__).parent.parent
DATABASE = PROJECT_DIR / "data" / "lot_ownership.duckdb"
OUTPUT_DIR = PROJECT_DIR / "data" / "exports"


def main() -> None:
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    gpkg = OUTPUT_DIR / "lot_ownership.gpkg"
    links_gpkg = OUTPUT_DIR / "lot_links.gpkg"
    for path in (gpkg, links_gpkg):
        path.unlink(missing_ok=True)
    with duckdb.connect(str(DATABASE), read_only=True) as con:
        con.sql("LOAD spatial")
        # DuckDB keeps coordinates as longitude, latitude, and GDAL needs to be told so
        con.sql("SET geometry_always_xy = true")
        con.sql(
            f"COPY lot_owners TO '{gpkg}' (FORMAT GDAL, DRIVER 'GPKG', LAYER_NAME 'lot_owners', "
            "SRS 'EPSG:4326', GEOMETRY_TYPE 'MULTIPOLYGON')"
        )
        con.sql(
            f"COPY lot_links TO '{links_gpkg}' (FORMAT GDAL, DRIVER 'GPKG', LAYER_NAME 'lot_links', "
            "SRS 'EPSG:4326', GEOMETRY_TYPE 'LINESTRING')"
        )
        con.sql(
            f"COPY (SELECT * EXCLUDE (geom) FROM lot_owners) TO '{OUTPUT_DIR / 'lot_owners.csv'}' (HEADER)"
        )
        con.sql(
            f"COPY (SELECT * EXCLUDE (geom) FROM lot_links) TO '{OUTPUT_DIR / 'lot_links.csv'}' (HEADER)"
        )

    # a second DuckDB COPY to the same GeoPackage replaces the file, so ogr2ogr adds the layer
    subprocess.run(["ogr2ogr", "-update", gpkg, links_gpkg], check=True)
    links_gpkg.unlink()

    for path in sorted(OUTPUT_DIR.iterdir()):
        print(path)


if __name__ == "__main__":
    main()
