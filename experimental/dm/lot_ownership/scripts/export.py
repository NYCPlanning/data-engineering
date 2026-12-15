"""Export the product tables. Run after `dbt build`.

Writes to data/exports/:

- lot_owners.gpkg, the lots with their polygons
- lot_owners.csv, the same without geometry
- lot_links.csv, the pairs of linked lots, which join to lots on bbl_a and bbl_b

    python scripts/export.py
"""

from pathlib import Path

import duckdb

PROJECT_DIR = Path(__file__).parent.parent
DATABASE = PROJECT_DIR / "data" / "lot_ownership.duckdb"
OUTPUT_DIR = PROJECT_DIR / "data" / "exports"


def main() -> None:
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    gpkg = OUTPUT_DIR / "lot_owners.gpkg"
    gpkg.unlink(missing_ok=True)
    with duckdb.connect(str(DATABASE), read_only=True) as con:
        con.sql("LOAD spatial")
        # DuckDB keeps coordinates as longitude, latitude, and GDAL needs to be told so
        con.sql("SET geometry_always_xy = true")
        con.sql(
            f"COPY lot_owners TO '{gpkg}' (FORMAT GDAL, DRIVER 'GPKG', LAYER_NAME 'lot_owners', "
            "SRS 'EPSG:4326', GEOMETRY_TYPE 'MULTIPOLYGON')"
        )
        con.sql(
            f"COPY (SELECT * EXCLUDE (geom) FROM lot_owners) TO '{OUTPUT_DIR / 'lot_owners.csv'}' (HEADER)"
        )
        con.sql(f"COPY lot_links TO '{OUTPUT_DIR / 'lot_links.csv'}' (HEADER)")

    for path in sorted(OUTPUT_DIR.iterdir()):
        print(path)


if __name__ == "__main__":
    main()
