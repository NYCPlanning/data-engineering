import pandas as pd

from . import Pool, cpu_count, engine
from .geo_utils import geocode_bn
from .utils import psql_insert_copy

if __name__ == "__main__":
    # Get BINs from current building footprints
    print("Loading current building footprint data...")
    import_current_footprints_sql = """SELECT bin FROM doitt_buildingfootprints;"""
    current_bins_df = pd.read_sql(import_current_footprints_sql, engine)

    # Get BINs from historic building footprints
    print("Loading historic building footprint data...")
    import_historic_footprints_sql = (
        """SELECT bin, doitt_id FROM doitt_buildingfootprints_historical;"""
    )
    historic_bins_df = pd.read_sql(import_historic_footprints_sql, engine)
    if historic_bins_df.empty:
        raise Exception(
            "No records retrieved from doitt_buildingfootprints_historical, update source data"
        )

    records = historic_bins_df.to_dict("records")

    # Geocode using BN function
    print("Geocoding historic footprints using BN function...")

    with Pool(processes=cpu_count()) as pool:
        it = pool.map(geocode_bn, records, 10000)
    historic_bins_df = pd.DataFrame(it)

    # Cast "bin" column to pandas integer type
    historic_bins_df["bin"] = pd.to_numeric(
        historic_bins_df["bin"], errors="coerce"
    ).astype("Int64")
    current_bins_df["bin"] = pd.to_numeric(
        current_bins_df["bin"], errors="coerce"
    ).astype("Int64")

    # Add a flag to historic_bins_df for bins in current_bins_df
    print(
        "Adding a column to historic footprints to flag bins that exist in current footprints..."
    )
    historic_bins_df["exists_in_current_building_footprints"] = (
        historic_bins_df["bin"].isin(current_bins_df["bin"]).astype(int)
    )

    historic_bins_df.to_sql(
        "all_results_historicalfootprintbin_padbin",
        con=engine,
        if_exists="replace",
        index=False,
        method=psql_insert_copy,
    )
