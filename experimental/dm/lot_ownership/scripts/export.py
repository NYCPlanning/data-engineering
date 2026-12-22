"""Export the product tables. Run after `dbt build`.

Writes to data/exports/:

- lot_ownership_<borough>.gpkg for each borough, like lot_ownership_bk.gpkg, with a lot_owners layer of the borough's
  lot polygons and a lot_links layer of lines between linked lots, for every pair with a lot in the borough
- lot_owners.parquet and lot_links.parquet, the same tables as GeoParquet
- lot_owners_<borough>.pmtiles for each borough, vector tiles of lot_owners for web maps like GeoLibre
- lot_owners.csv and lot_links.csv, the same without geometry. lot_links joins to lots on bbl_a and bbl_b.

    python scripts/export.py
"""

import subprocess
from pathlib import Path

import duckdb
from freestiler import freestile_query

PROJECT_DIR = Path(__file__).parent.parent
DATABASE = PROJECT_DIR / "data" / "lot_ownership.duckdb"
OUTPUT_DIR = PROJECT_DIR / "data" / "exports"


def write_borough_gpkg(con: duckdb.DuckDBPyConnection, borough: str) -> None:
    gpkg = OUTPUT_DIR / f"lot_ownership_{borough.lower()}.gpkg"
    links_gpkg = OUTPUT_DIR / f"lot_links_{borough.lower()}.gpkg"
    for path in (gpkg, links_gpkg):
        path.unlink(missing_ok=True)
    con.sql(
        f"COPY (SELECT * FROM lot_owners WHERE borough = '{borough}') TO '{gpkg}' "
        "(FORMAT GDAL, DRIVER 'GPKG', LAYER_NAME 'lot_owners', SRS 'EPSG:4326', GEOMETRY_TYPE 'MULTIPOLYGON')"
    )
    con.sql(
        f"COPY (SELECT * FROM lot_links WHERE '{borough}' IN (borough_a, borough_b)) TO '{links_gpkg}' "
        "(FORMAT GDAL, DRIVER 'GPKG', LAYER_NAME 'lot_links', SRS 'EPSG:4326', GEOMETRY_TYPE 'LINESTRING')"
    )
    # a second DuckDB COPY to the same GeoPackage replaces the file, so ogr2ogr adds the layer
    subprocess.run(["ogr2ogr", "-update", gpkg, links_gpkg], check=True)
    links_gpkg.unlink()


def write_borough_pmtiles(borough: str) -> None:
    # freestiler runs its own DuckDB, so it reads the GeoParquet export. It fails on a null geometry.
    freestile_query(
        f"SELECT * FROM read_parquet('{OUTPUT_DIR / 'lot_owners.parquet'}') "
        f"WHERE borough = '{borough}' AND geom IS NOT NULL",
        str(OUTPUT_DIR / f"lot_owners_{borough.lower()}.pmtiles"),
        layer_name="lot_owners",
        min_zoom=10,
        max_zoom=14,
        quiet=True,
    )


def main() -> None:
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    with duckdb.connect(str(DATABASE), read_only=True) as con:
        con.sql("LOAD spatial")
        # DuckDB keeps coordinates as longitude, latitude, and GDAL needs to be told so
        con.sql("SET geometry_always_xy = true")
        boroughs = [
            row[0]
            for row in con.sql(
                "SELECT DISTINCT borough FROM lot_owners ORDER BY 1"
            ).fetchall()
        ]
        for borough in boroughs:
            write_borough_gpkg(con, borough)
        # Sorted along a Hilbert curve, nearby rows share row groups, so a reader can skip the row groups outside
        # an area by their bounding boxes. BOTH writes Parquet's native geometry type, which has those bounding
        # boxes, and GeoParquet 1.0 metadata for older readers.
        for table in ("lot_owners", "lot_links"):
            con.sql(
                f"COPY (SELECT * FROM {table} ORDER BY "
                f"ST_Hilbert(geom, (SELECT ST_Extent(ST_Extent_Agg(geom)) FROM {table})) NULLS LAST) "
                f"TO '{OUTPUT_DIR / f'{table}.parquet'}' (FORMAT PARQUET, GEOPARQUET_VERSION 'BOTH')"
            )
        con.sql(
            f"COPY (SELECT * EXCLUDE (geom) FROM lot_owners) TO '{OUTPUT_DIR / 'lot_owners.csv'}' (HEADER)"
        )
        con.sql(
            f"COPY (SELECT * EXCLUDE (geom) FROM lot_links) TO '{OUTPUT_DIR / 'lot_links.csv'}' (HEADER)"
        )

    for borough in boroughs:
        write_borough_pmtiles(borough)

    for path in sorted(OUTPUT_DIR.iterdir()):
        print(path)


if __name__ == "__main__":
    main()
