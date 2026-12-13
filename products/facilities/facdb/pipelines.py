import datetime
import importlib
import json
import re
from io import StringIO
from pathlib import Path
from typing import TypeGuard

import geopandas as gpd
import pandas as pd

from facdb.utility.utils import format_field_names, hash_each_row, sanitize_df

from .geocode.function1B import Function1B
from .geocode.functionBL import FunctionBL
from .geocode.functionBN import FunctionBN
from .geocode.parseAddress import parse_address, use_airport_name


def bpl_libraries(df: pd.DataFrame):
    df["zipcode"] = df.address.apply(lambda x: str(x)[-6:])
    df["borough"] = "Brooklyn"
    df = sanitize_df(df)
    df = parse_address(df, raw_address_field="address")
    df = Function1B(
        street_name_field="parsed_sname",
        house_number_field="parsed_hnum",
        borough_field="borough",
        zipcode_field="zipcode",
    ).geocode_a_dataframe(df)
    return df


def nypl_libraries(df: pd.DataFrame):
    df = sanitize_df(df)
    df = parse_address(df, raw_address_field="address")
    df = Function1B(
        street_name_field="parsed_sname",
        house_number_field="parsed_hnum",
        borough_field="locality",
        zipcode_field="zipcode",
    ).geocode_a_dataframe(df)
    return df


def dca_operatingbusinesses(df: pd.DataFrame):
    industry = [
        "Scrap Metal Processor",
        "Parking Lot",
        "Garage",
        "Garage and Parking Lot",
        "Garage & Parking Lot",
        "Tow Truck Company",
    ]
    today = datetime.datetime.today()
    covid_freeze = datetime.datetime.strptime("03/12/2020", "%m/%d/%Y")
    df["expiration_date"] = pd.to_datetime(df["expiration_date"], format="%m/%d/%Y")
    # fmt:off
    df = df.loc[((df["expiration_date"] >= today) & (df.business_category == "Scrap Metal Processor"))|((df["expiration_date"] >= covid_freeze) & (df.business_category != "Scrap Metal Processor")), :]\
        .loc[df.business_category.isin(industry), :]
    # fmt:on
    df = sanitize_df(df)
    df = FunctionBN(bin_field="bin").geocode_a_dataframe(df)
    df = FunctionBL(bbl_field="bbl").geocode_a_dataframe(df)
    df = Function1B(
        street_name_field="address_street_name",
        house_number_field="address_building",
        borough_field="address_borough",
        zipcode_field="address_zip",
    ).geocode_a_dataframe(df)
    return df


def dcla_culturalinstitutions(df: pd.DataFrame):
    df["zipcode"] = df.postcode.apply(lambda x: str(x)[:5])
    df = sanitize_df(df)
    df = parse_address(df, raw_address_field="address")
    df = Function1B(
        street_name_field="parsed_sname",
        house_number_field="parsed_hnum",
        borough_field="borough",
        zipcode_field="zipcode",
    ).geocode_a_dataframe(df)
    df = FunctionBN(bin_field="bin").geocode_a_dataframe(df)
    df = FunctionBL(bbl_field="bbl").geocode_a_dataframe(df)
    return df


def dcp_colp(df: pd.DataFrame):
    df["bbl"] = df.bbl.str.split(pat=".").str[0]
    df = sanitize_df(df)
    df = Function1B(
        street_name_field="sname", house_number_field="hnum", borough_field="borough"
    ).geocode_a_dataframe(df)
    df = FunctionBL(bbl_field="bbl").geocode_a_dataframe(df)
    return df


def dcp_pops(df: pd.DataFrame):
    df = sanitize_df(df)
    df = FunctionBN(bin_field="bin").geocode_a_dataframe(df)
    df = FunctionBL(bbl_field="bbl").geocode_a_dataframe(df)
    df = Function1B(
        street_name_field="street_name",
        house_number_field="address_number",
        borough_field="borough_name",
        zipcode_field="zip_code",
    ).geocode_a_dataframe(df)
    return df


def dcp_sfpsd(df: pd.DataFrame):
    df = sanitize_df(df)
    return df


def dep_wwtc(df: pd.DataFrame):
    df = sanitize_df(df)
    df = Function1B(
        street_name_field="street_name",
        house_number_field="house_number",
        zipcode_field="zipcode",
    ).geocode_a_dataframe(df)
    return df


def dfta_contracts(df: pd.DataFrame):
    df = sanitize_df(df)
    df = parse_address(df, raw_address_field="programaddress")
    df = Function1B(
        street_name_field="parsed_sname",
        house_number_field="parsed_hnum",
        zipcode_field="postcode",
    ).geocode_a_dataframe(df)
    return df


def doe_busroutesgarages(df: pd.DataFrame):
    # SCHOOL_YEAR = f"{datetime.date.today().year-1}-{datetime.date.today().year}"
    SCHOOL_YEAR = "2019-2020"  # No records from 2020-2021 school year
    df = df.loc[df.school_year == SCHOOL_YEAR, :]
    df = sanitize_df(df)
    df = parse_address(df, raw_address_field="garage__street_address")
    df = Function1B(
        street_name_field="parsed_sname",
        house_number_field="parsed_hnum",
        borough_field="garage_city",
        zipcode_field="garage_zip",
    ).geocode_a_dataframe(df)
    return df


def doe_lcgms(df: pd.DataFrame):
    df = sanitize_df(df)
    df = parse_address(df, raw_address_field="primary_address")
    df = FunctionBL(bbl_field="borough_block_lot").geocode_a_dataframe(df)
    df = Function1B(
        street_name_field="parsed_sname",
        house_number_field="parsed_hnum",
        borough_field="city",
        zipcode_field="zip",
    ).geocode_a_dataframe(df)
    return df


def doe_universalprek(df: pd.DataFrame):
    df = sanitize_df(df)
    df = parse_address(df, raw_address_field="address")
    df = Function1B(
        street_name_field="parsed_sname",
        house_number_field="parsed_hnum",
        borough_field="borough",
        zipcode_field="zip_code",
    ).geocode_a_dataframe(df)
    return df


def dohmh_childcare(df: pd.DataFrame):
    df = sanitize_df(df)
    df = parse_address(df, raw_address_field="address")
    df = FunctionBN(bin_field="bin").geocode_a_dataframe(df)
    df = Function1B(
        street_name_field="parsed_sname",
        house_number_field="parsed_hnum",
        borough_field="borough",
        zipcode_field="zipcode",
    ).geocode_a_dataframe(df)
    return df


def dohmh_daycare(df: pd.DataFrame):
    df = sanitize_df(df)
    df = FunctionBN(bin_field="building_identification_number").geocode_a_dataframe(df)
    df = Function1B(
        street_name_field="street",
        house_number_field="building",
        borough_field="borough",
        zipcode_field="zipcode",
    ).geocode_a_dataframe(df)
    return df


def dot_bridgehouses(df: pd.DataFrame):
    df["address"] = df.address.apply(str).replace("n/a", None)
    df = sanitize_df(df)
    df = parse_address(df, raw_address_field="site")
    df = Function1B(
        street_name_field="parsed_sname",
        house_number_field="parsed_hnum",
        borough_field="boroname",
    ).geocode_a_dataframe(df)
    return df


def dot_pedplazas(df: pd.DataFrame):
    df = sanitize_df(df)
    return df


def dpr_parksproperties(df: pd.DataFrame):
    # str(x), not .astype(str) first: under pandas' Arrow-backed string dtype
    # (default under future.infer_string, pandas 3.x), .astype(str) can leave a
    # missing zipcode as an actual float nan instead of stringifying it, and
    # x[:5] on a float crashes. Python's built-in str() per-element is reliable
    # regardless of backing dtype.
    df["zipcode"] = df.zipcode.apply(lambda x: str(x)[:5])
    df["boro"] = df.borough.map(
        {
            "M": "Manhattan",
            "X": "Bronx",
            "B": "Brooklyn",
            "Q": "Queens",
            "R": "Staten Island",
        }
    )
    df = sanitize_df(df)
    df = parse_address(df, raw_address_field="address")
    df = Function1B(
        street_name_field="parsed_sname",
        house_number_field="parsed_hnum",
        borough_field="boro",
        zipcode_field="zipcode",
    ).geocode_a_dataframe(df)
    return df


def _geocoded(geo: str | None) -> TypeGuard[str]:
    """Whether a geocode placed the record. Dummy lots (lot 9999) return code 00
    without coordinates."""
    if not isinstance(geo, str):
        return False
    result = json.loads(geo)["result"]
    return result["geo_grc"] in ("00", "01") and bool(result.get("geo_latitude"))


def _result_bbl(geo: str | None) -> str | None:
    if not _geocoded(geo):
        return None
    return json.loads(geo)["result"]["geo_bbl"] or None


def _listed_bbls(listed: str | None) -> list[str]:
    """BBLs in an agency's BBL field. A range like "3013420019 - 3013420038" on one
    block stands for every lot in it."""
    if not isinstance(listed, str):
        return []
    bbls = re.findall(r"\d{10}", listed)
    for start, end in re.findall(r"(\d{10})\s*-\s*(\d{10})", listed):
        if start[:6] == end[:6]:
            lots = range(int(start[6:]), int(end[6:]) + 1)
            bbls += [f"{start[:6]}{lot:04d}" for lot in lots]
    return sorted(set(bbls))


def _confirmed_bbl(row: pd.Series) -> str | None:
    """Pick the one listed BBL that the agency's BIN or address also lands on."""
    listed = _listed_bbls(row.bbl_listed)
    if len(listed) == 1:
        return listed[0]
    for geo in (row.geo_bn, row.geo_1b):
        if (bbl := _result_bbl(geo)) in listed:
            return bbl
    return None


def _geocode_agency_list(
    df: pd.DataFrame,
    address_field: str,
    borough_field: str,
    zipcode_field: str,
    bbl_field: str = "bbl",
    bin_field: str | None = "bin",
) -> pd.DataFrame:
    """Geocode an agency facility list so the agency's own BIN or BBL places each record.

    FacDB places a record by its address geocode when it has one, so that geocode is
    dropped wherever the agency's BIN or BBL works. The source SQL and
    agency_bin_bbl_conflicts still read it from geo_1b_address.
    """
    df["bbl_listed"] = df[bbl_field]
    if bin_field is None:
        df["bin"] = None
    else:
        df["bin"] = df[bin_field].str.strip()
        # Agencies fill in placeholder BINs like 1000000 and 1999999
        df.loc[df.bin.str.fullmatch(r"[1-5](0{6}|9{6})", na=False), "bin"] = None
    df = sanitize_df(df)
    df = FunctionBN(bin_field="bin").geocode_a_dataframe(df)
    df = parse_address(df, raw_address_field=address_field)
    df = Function1B(
        street_name_field="parsed_sname",
        house_number_field="parsed_hnum",
        borough_field=borough_field,
        zipcode_field=zipcode_field,
    ).geocode_a_dataframe(df)
    # A row can list several lots. Keep one only when another identifier confirms
    # it, so the order the agency listed them in doesn't decide.
    # object dtype keeps a missing BBL as None. Inferred str dtype would make it NaN,
    # which the geocoder writes into its JSON.
    df["bbl"] = pd.Series(
        [_confirmed_bbl(row) for _, row in df.iterrows()], index=df.index, dtype=object
    )
    df = FunctionBL(bbl_field="bbl").geocode_a_dataframe(df)
    df["geo_1b_address"] = df.geo_1b
    placed_by_agency = df.geo_bn.map(_geocoded) | df.geo_bl.map(_geocoded)
    df.loc[placed_by_agency, "geo_1b"] = None
    return df


def dsny_facilities(df: pd.DataFrame):
    df = df[
        (df.asset_status == "Active") & (df.sensitivity_status == "Not Sensitive")
    ].copy()
    return _geocode_agency_list(
        df, address_field="address", borough_field="borough", zipcode_field="zipcode"
    )


def dot_facilities(df: pd.DataFrame):
    # DOT fills in unique_site_filter on one row per site. The other rows describe a
    # site's floors and divisions, and a summary table sits below the sites.
    df = df[df.unique_site_filter.notna() & (df.status_of_occupancy == "Active")]
    return _geocode_agency_list(
        df.copy(),
        address_field="address",
        borough_field="borough",
        zipcode_field="zip_code",
        bin_field=None,
    )


# AIMS surveys shelters and juvenile justice buildings, but FacDB doesn't publish
# their locations
_AIMS_EXCLUDED_CLASSES = ["SHELTERS", "NON-SHELTERS", "JUVENILE JUSTICE BUILDINGS"]


def omb_aims_buildings(df: pd.DataFrame):
    # The file also lists buildings AIMS hasn't surveyed, which have no scores
    df = df[
        df.condition_score.notna() & ~df.class_name.isin(_AIMS_EXCLUDED_CLASSES)
    ].copy()
    return _geocode_agency_list(
        df,
        address_field="address",
        borough_field="borough",
        zipcode_field="address_zip",
    )


def hra_facilities(df: pd.DataFrame):
    df["confidential"] = df.asset_name2.str.contains("Confidential", na=False)
    return _geocode_agency_list(
        df, address_field="address1", borough_field="borough", zipcode_field="zip"
    )


def dohmh_facilities(df: pd.DataFrame):
    # The leased sites follow a "Leased Sites" row and a repeated header
    df = df[df.asset_name.notna() & ~df.asset_name.isin(["Leased Sites", "asset_name"])]
    return _geocode_agency_list(
        df.copy(),
        address_field="address1",
        borough_field="borough",
        zipcode_field="zip",
    )


_BOROUGH_CODES = {"MN": "1", "BX": "2", "BK": "3", "QN": "4", "SI": "5"}
_BOROUGH_SUFFIX = re.compile(
    r"\s+(Manhattan|Bronx|Brooklyn|Queens|Staten Island)(\s+NY)?(\s+\d{5})?$",
    re.IGNORECASE,
)


def _acs_bbl(row: pd.Series) -> str | None:
    """ACS gives borough, block and lot separately, joining two lots with "&"."""
    if pd.isna(row.block) or pd.isna(row.lot):
        return None
    blocks = re.findall(r"\d+", row.block)
    lots = re.findall(r"\d+", row.lot)
    if not blocks or len(blocks) != len(lots):
        return None
    return " ".join(
        f"{row.borough_code}{int(b):05d}{int(lot):04d}" for b, lot in zip(blocks, lots)
    )


def acs_facilities(df: pd.DataFrame):
    """ACS's sheet stacks three tables, each with its own columns: leased sites, ACS
    space in DCAS buildings, and named facilities. A site can be in more than one."""
    leased = df[df.site_building_number.str.fullmatch(r"\d+", na=False)].copy()
    leased["section"] = "leased"
    leased["street_address"] = leased.address

    named = df[df.city.isin(["City Owned", "State Owned"])].copy()
    named["section"] = "named"
    named["facility_name"] = named.site_building_number
    named["ownership"] = named.city
    suffix = named.address.str.extract(_BOROUGH_SUFFIX)[0].str.upper()
    named["borough_code"] = suffix.map(
        {
            "MANHATTAN": "1",
            "BRONX": "2",
            "BROOKLYN": "3",
            "QUEENS": "4",
            "STATEN ISLAND": "5",
        }
    )
    named["street_address"] = named.address.str.replace(_BOROUGH_SUFFIX, "", regex=True)

    dcas = df[
        df.boro.isin(_BOROUGH_CODES)
        & ~df.site_building_number.str.fullmatch(r"\d+", na=False)
    ].copy()
    dcas["section"] = "dcas"
    dcas["borough_code"] = dcas.boro.map(_BOROUGH_CODES)
    dcas["street_address"] = dcas.address

    # Non-secure detention and limited secure placement sites aren't published
    leased = leased[leased.building_use != "LSP"]
    named = named[
        ~named.facility_name.str.contains(
            "NON SECURED DETENTION|LIMITED SECURED PLACEMENT", na=False
        )
    ]

    sites = pd.concat([leased, named, dcas], ignore_index=True)
    sites["site_key"] = (
        sites.street_address.str.upper()
        .str.replace(r"\s+", " ", regex=True)
        .str.replace(r" AVE$", " AVENUE", regex=True)
        .str.replace(r" ST$", " STREET", regex=True)
        + sites.borough_code
    )
    # One record per site. A leased row has the BBL and building use, and a named
    # row has the facility's name and ownership.
    named_info = sites[sites.section == "named"].set_index("site_key")[
        ["facility_name", "ownership"]
    ]
    sites["section_order"] = sites.section.map({"leased": 0, "named": 1, "dcas": 2})
    sites = sites.sort_values("section_order").drop_duplicates("site_key")
    sites = sites.drop(columns=["facility_name", "ownership"]).join(
        named_info, on="site_key"
    )
    sites["bbl"] = pd.Series(
        [_acs_bbl(row) for _, row in sites.iterrows()], index=sites.index, dtype=object
    )
    return _geocode_agency_list(
        sites.drop(columns=["section_order", "site_key"]),
        address_field="street_address",
        borough_field="borough_code",
        zipcode_field="zip",
        bin_field=None,
    )


def dsny_specialwastedrop(df: pd.DataFrame):
    df = sanitize_df(df)
    df = parse_address(df, raw_address_field="address")
    df = Function1B(
        street_name_field="parsed_sname",
        house_number_field="parsed_hnum",
        borough_field="boro",
        zipcode_field="zip",
    ).geocode_a_dataframe(df)
    return df


def dsny_donatenycdirectory(df: pd.DataFrame):
    df["bbl"] = df.bbl.fillna(0).astype(float).astype(int)
    df = df[
        df["categoriesaccepted"].notna()
        & df["categoriesaccepted"].str.contains("Clothing")
    ]
    df = sanitize_df(df)
    df = FunctionBN(bin_field="bin").geocode_a_dataframe(df)
    df = FunctionBL(bbl_field="bbl").geocode_a_dataframe(df)
    df = Function1B(
        street_name_field="street", house_number_field="number", borough_field="borough"
    ).geocode_a_dataframe(df)
    return df


def dsny_leafdrop(df: pd.DataFrame):
    df["bbl"] = df.bbl.fillna(0).astype(float).astype(int)
    df = sanitize_df(df)
    df = FunctionBN(bin_field="bin").geocode_a_dataframe(df)
    df = FunctionBL(bbl_field="bbl").geocode_a_dataframe(df)
    df = parse_address(df, raw_address_field="address")
    df = Function1B(
        street_name_field="parsed_sname",
        house_number_field="parsed_hnum",
        borough_field="borough",
        zipcode_field="zipcode",
    ).geocode_a_dataframe(df)
    return df


def dsny_fooddrop(df: pd.DataFrame):
    def _loc_to_zipcode(location):
        location_str = str(location)
        return location_str[:-5] if location_str[:-5].isnumeric() else None

    df["zip_code"] = df["location"].apply(_loc_to_zipcode)
    df = sanitize_df(df)
    df = parse_address(df, raw_address_field="location")
    df = Function1B(
        street_name_field="parsed_sname",
        house_number_field="parsed_hnum",
        borough_field="borough",
        zipcode_field="zip_code",
    ).geocode_a_dataframe(df)
    return df


def dsny_electronicsdrop(df: pd.DataFrame):
    df["bbl"] = df.bbl.fillna(0).astype(float).astype(int)
    df = sanitize_df(df)
    df = FunctionBN(bin_field="bin").geocode_a_dataframe(df)
    df = FunctionBL(bbl_field="bbl").geocode_a_dataframe(df)
    df = Function1B(
        street_name_field="street",
        house_number_field="number",
        borough_field="borough",
        zipcode_field="zipcode",
    ).geocode_a_dataframe(df)
    return df


def dycd_service_sites(df: pd.DataFrame):
    def _nan_to_string(value: object) -> str:
        return str(value).replace("nan", "")

    df["address"] = df["street_address"].apply(_nan_to_string)
    df["zipcode"] = df["postcode"].apply(_nan_to_string)
    df["latitude"] = df["latitude"].apply(_nan_to_string)
    df["longitude"] = df["longitude"].apply(_nan_to_string)
    df = sanitize_df(df)
    df = parse_address(df, raw_address_field="address")
    df = FunctionBN(bin_field="bin").geocode_a_dataframe(df)
    df = FunctionBL(bbl_field="bbl").geocode_a_dataframe(df)
    df = Function1B(
        street_name_field="parsed_sname",
        house_number_field="parsed_hnum",
        borough_field="borough__community",
        zipcode_field="zipcode",
    ).geocode_a_dataframe(df)
    return df


def fbop_corrections(df: pd.DataFrame):
    df = sanitize_df(df)
    df = parse_address(df, raw_address_field="address")
    df = Function1B(
        street_name_field="parsed_sname",
        house_number_field="parsed_hnum",
        borough_field="city",
        zipcode_field="zipcode",
    ).geocode_a_dataframe(df)
    return df


def fdny_firehouses(df: pd.DataFrame):
    df["cleaned_address"] = df["facilityaddress"].map(
        lambda x: re.sub("[^A-Za-z0-9- ]+", "", str(x))
    )
    research = (
        "facilityname,facilityaddress,borough,postcode,geom\n"
        'Engine 261/Ladder 116,37-20 29 street,Queens,11101,"POINT (-73.9354517 40.755397)"\n'
        'Marine 1,Little West 12th Street/Hudson River,Manhattan,10014,"POINT (-74.0118215 40.7406884)"\n'
        'Engine 307/Ladder 154,81-17 Northern Blvd,Queens,11372,"POINT (-73.8877877 40.755805)"\n'
    )
    # dtype=str: postcode would otherwise read as int64 while the other columns read
    # as pandas' str dtype, and assigning that mixed-dtype .values into df.loc below
    # fails with "Invalid value for dtype 'str'" under pandas' Arrow-backed string
    # dtype (default under future.infer_string, pandas 3.x).
    df_research = pd.read_csv(StringIO(research), dtype=str)
    matched = df_research.facilityname.isin(df.facilityname)
    df.loc[
        df.facilityname.isin(df_research.facilityname),
        ["facilityaddress", "borough", "postcode"],
    ] = df_research.loc[matched, ["facilityaddress", "borough", "postcode"]].values
    # geom is shapely geometry, not text, so the WKT above has to be parsed rather than
    # assigned alongside the string columns.
    df.loc[df.facilityname.isin(df_research.facilityname), "geom"] = (
        gpd.GeoSeries.from_wkt(df_research.loc[matched, "geom"]).values
    )
    df = sanitize_df(df)
    df = parse_address(df, raw_address_field="cleaned_address")
    df = FunctionBN(bin_field="bin").geocode_a_dataframe(df)
    df = FunctionBL(bbl_field="bbl").geocode_a_dataframe(df)
    df = Function1B(
        street_name_field="parsed_sname",
        house_number_field="parsed_hnum",
        borough_field="borough",
        zipcode_field="postcode",
    ).geocode_a_dataframe(df)
    return df


def foodbankny_foodbanks(df: pd.DataFrame):
    df = sanitize_df(df)
    df = parse_address(df, raw_address_field="address_1")
    df = Function1B(
        street_name_field="parsed_sname",
        house_number_field="parsed_hnum",
        zipcode_field="address_4",
    ).geocode_a_dataframe(df)
    return df


def hra_snapcenters(df: pd.DataFrame):
    df = sanitize_df(df)
    df = FunctionBN(bin_field="bin").geocode_a_dataframe(df)
    df = FunctionBL(bbl_field="bbl").geocode_a_dataframe(df)
    df = parse_address(df, raw_address_field="street_address")
    df = Function1B(
        street_name_field="parsed_sname",
        house_number_field="parsed_hnum",
        borough_field="borough",
        zipcode_field="postcode",
    ).geocode_a_dataframe(df)
    return df


def hra_jobcenters(df: pd.DataFrame):
    df = sanitize_df(df)
    df = FunctionBN(bin_field="bin").geocode_a_dataframe(df)
    df = FunctionBL(bbl_field="bbl").geocode_a_dataframe(df)
    df = parse_address(df, raw_address_field="street_address")
    df = Function1B(
        street_name_field="parsed_sname",
        house_number_field="parsed_hnum",
        borough_field="borough",
        zipcode_field="postcode",
    ).geocode_a_dataframe(df)
    return df


def hra_medicaid(df: pd.DataFrame):
    df = sanitize_df(df)
    df = FunctionBN(bin_field="bin").geocode_a_dataframe(df)
    df = FunctionBL(bbl_field="bbl").geocode_a_dataframe(df)
    df = parse_address(df, raw_address_field="street_address")
    df = Function1B(
        street_name_field="parsed_sname",
        house_number_field="parsed_hnum",
        borough_field="borough",
        zipcode_field="postcode",
    ).geocode_a_dataframe(df)
    return df


def moeo_socialservicesitelocations_sites(df: pd.DataFrame):
    df["borough"] = df.borough.str.upper()
    df["bbl"] = df.bbl.replace("undefinedundefinedundefined", None)
    df["bbl"] = df.bbl.fillna(0).astype(float).astype(int)
    df["bin"] = df.bin.fillna(0).astype(float).astype(int)
    df["postcode"] = df.bbl.fillna(0).astype(float).astype(int)
    df["postcode"] = df.postcode.astype(str).apply(lambda x: x[:5])
    df = sanitize_df(df)
    df = FunctionBN(bin_field="bin").geocode_a_dataframe(df)
    df = FunctionBL(bbl_field="bbl").geocode_a_dataframe(df)
    df = parse_address(df, raw_address_field="address_1")
    df = Function1B(
        street_name_field="parsed_sname",
        house_number_field="parsed_hnum",
        borough_field="borough",
        zipcode_field="postcode",
    ).geocode_a_dataframe(df)
    return df


def nycdoc_corrections(df: pd.DataFrame):
    df = sanitize_df(df)
    df = Function1B(
        street_name_field="street_name",
        house_number_field="house_number",
        zipcode_field="zipcode",
    ).geocode_a_dataframe(df)
    return df


def nycha_communitycenters(df: pd.DataFrame):
    df = sanitize_df(df)
    df = FunctionBN(bin_field="bin").geocode_a_dataframe(df)
    df = FunctionBL(bbl_field="bbl").geocode_a_dataframe(df)
    df = parse_address(df, raw_address_field="address")
    df = Function1B(
        street_name_field="parsed_sname",
        house_number_field="parsed_hnum",
        borough_field="borough",
    ).geocode_a_dataframe(df)
    return df


def nycha_policeservice(df: pd.DataFrame):
    df = sanitize_df(df)
    df = parse_address(df, raw_address_field="address")
    df = Function1B(
        street_name_field="parsed_sname",
        house_number_field="parsed_hnum",
        borough_field="borough",
        zipcode_field="zipcode",
    ).geocode_a_dataframe(df)
    return df


def nycourts_courts(df: pd.DataFrame):
    df = sanitize_df(df)
    df = parse_address(df, raw_address_field="address")
    df = Function1B(
        street_name_field="parsed_sname",
        house_number_field="parsed_hnum",
        borough_field="borough",
        zipcode_field="zipcode",
    ).geocode_a_dataframe(df)
    return df


def nysdec_lands(df: pd.DataFrame):
    df = df[df.county.isin(["NEW YORK", "KINGS", "BRONX", "QUEENS", "RICHMOND"])]
    df = sanitize_df(df)
    return df


def nysdec_solidwaste(df: pd.DataFrame):
    df = df[df.county.isin(["New York", "Kings", "Bronx", "Queens", "Richmond"])]
    df = sanitize_df(df)
    df = parse_address(df, raw_address_field="location_address")
    df = Function1B(
        street_name_field="parsed_sname",
        house_number_field="parsed_hnum",
        borough_field="county",
        zipcode_field="zip_code",
    ).geocode_a_dataframe(df)
    return df


def nysdoccs_corrections(df: pd.DataFrame):
    df["zipcode"] = df.zipcode.apply(lambda x: str(x)[:5])
    df = df[df.county.isin(["New York", "Kings", "Bronx", "Queens", "Richmond"])]
    df = sanitize_df(df)
    df = Function1B(
        street_name_field="street_name",
        house_number_field="house_number",
        borough_field="county",
        zipcode_field="zipcode",
    ).geocode_a_dataframe(df)
    return df


def nysdoh_healthfacilities(df: pd.DataFrame):
    df = df.loc[
        df.facility_county.isin(["New York", "Kings", "Bronx", "Queens", "Richmond"]), :
    ].copy()
    df["zipcode"] = df.facility_zip_code.apply(lambda x: str(x)[:5])
    df = sanitize_df(df)
    df = parse_address(df, raw_address_field="facility_address_1")
    df = Function1B(
        street_name_field="parsed_sname",
        house_number_field="parsed_hnum",
        borough_field="facility_county",
        zipcode_field="zipcode",
    ).geocode_a_dataframe(df)
    return df


def nysdoh_nursinghomes(df: pd.DataFrame):
    df = df[df.county.isin(["New York", "Kings", "Bronx", "Queens", "Richmond"])]
    df = sanitize_df(df)
    df = parse_address(df, raw_address_field="street_address")
    df = Function1B(
        street_name_field="parsed_sname",
        house_number_field="parsed_hnum",
        borough_field="county",
        zipcode_field="zip",
    ).geocode_a_dataframe(df)
    return df


def nysed_nonpublicenrollment(df: pd.DataFrame):
    df = sanitize_df(df)
    return df


def sca_enrollment_capacity(df: pd.DataFrame):
    df = sanitize_df(df)
    return df


def nysed_activeinstitutions(df: pd.DataFrame):
    df = df[
        df.county_description.isin(["NEW YORK", "KINGS", "BRONX", "QUEENS", "RICHMOND"])
    ]
    df = sanitize_df(df)
    df = parse_address(df, raw_address_field="physical_address_line1")
    df = Function1B(
        street_name_field="parsed_sname",
        house_number_field="parsed_hnum",
        borough_field="county_description",
        zipcode_field="physical_zipcd5",
    ).geocode_a_dataframe(df)
    return df


def nysoasas_programs(df: pd.DataFrame):
    df = df[
        df.program_county.isin(["New York", "Kings", "Bronx", "Queens", "Richmond"])
    ]
    df = sanitize_df(df)
    df = parse_address(df, raw_address_field="program_street_address")
    df = Function1B(
        street_name_field="parsed_sname",
        house_number_field="parsed_hnum",
        borough_field="program_county",
        zipcode_field="program_zip_code",
    ).geocode_a_dataframe(df)
    return df


def nysocfs_childcare(df: pd.DataFrame):
    # family day care is home-based; school-age programs (SACC) aren't day care
    # nysocfs_childcare.sql drops expired licenses
    df = df[df.program_type.isin(["FDC", "GFDC"]) & (df.address_omitted != "Y")]
    df = sanitize_df(df)
    df["address"] = df.street_number + " " + df.street_name
    df = Function1B(
        street_name_field="street_name",
        house_number_field="street_number",
        borough_field="county",
        zipcode_field="zip_code",
    ).geocode_a_dataframe(df)
    return df


def nysomh_mentalhealth(df: pd.DataFrame):
    df = df[
        df.program_county.isin(["New York", "Kings", "Bronx", "Queens", "Richmond"])
    ]
    df = sanitize_df(df)
    df = parse_address(df, raw_address_field="program_address_1")
    df = Function1B(
        street_name_field="parsed_sname",
        house_number_field="parsed_hnum",
        borough_field="program_county",
        zipcode_field="program_zip",
    ).geocode_a_dataframe(df)
    return df


def nysopwdd_providers(df: pd.DataFrame):
    df = df[df.county.isin(["BRONX", "NEW YORK", "KINGS", "QUEENS", "RICHMOND"])]
    df = sanitize_df(df)
    df = parse_address(df, raw_address_field="street_address")
    df = Function1B(
        street_name_field="parsed_sname",
        house_number_field="parsed_hnum",
        borough_field="county",
        zipcode_field="zip_code",
    ).geocode_a_dataframe(df)
    return df


def nysparks_historicplaces(df: pd.DataFrame):
    df = df[df.countyname.isin(["Bronx", "New York", "Kings", "Queens", "Richmond"])]
    df = sanitize_df(df)
    return df


def nysparks_parks(df: pd.DataFrame):
    df = df[df.county.isin(["Bronx", "New York", "Kings", "Queens", "Richmond"])]
    df = sanitize_df(df)
    return df


def qpl_libraries(df: pd.DataFrame):
    df = sanitize_df(df)
    df = parse_address(df, raw_address_field="address")
    df = Function1B(
        street_name_field="parsed_sname",
        house_number_field="parsed_hnum",
        zipcode_field="zip_code",
    ).geocode_a_dataframe(df)
    return df


def sbs_workforce1(df: pd.DataFrame):
    df = sanitize_df(df)
    df = FunctionBL(bbl_field="bbl").geocode_a_dataframe(df)
    df = FunctionBN(bin_field="bin").geocode_a_dataframe(df)
    df = Function1B(
        street_name_field="street",
        house_number_field="number",
        borough_field="borough",
        zipcode_field="postcode",
    ).geocode_a_dataframe(df)
    return df


def uscourts_courts(df: pd.DataFrame):
    df["zipcode"] = df.buildingzip.apply(lambda x: str(x)[:5])
    df = sanitize_df(df)
    df = parse_address(df, raw_address_field="buildingaddress")
    df = Function1B(
        street_name_field="parsed_sname",
        house_number_field="parsed_hnum",
        zipcode_field="zipcode",
    ).geocode_a_dataframe(df)
    return df


def usdot_airports(df: pd.DataFrame):
    df = df.loc[
        (df["state_name"] == "NEW YORK")
        & (df.county.isin(["NEW YORK", "KINGS", "BRONX", "QUEENS", "RICHMOND"])),
        :,
    ].copy()
    # 1B can geocode free form address if we pass it into street_name
    df["zipcode"] = df["manager_city_state_zip"].str[-5:]
    df["airport_name"] = ""
    df.loc[df.name == "JOHN F KENNEDY INTL", "airport_name"] = (
        "JOHN F KENNEDY INTL AIRPORT"
    )
    df.loc[df.name == "LAGUARDIA", "airport_name"] = "LAGUARDIA AIRPORT"
    df = sanitize_df(df)
    df = parse_address(df, raw_address_field="manager_address")
    df = use_airport_name(df)
    df = Function1B(
        street_name_field="parsed_sname",
        house_number_field="parsed_hnum",
        borough_field="county",
        zipcode_field="zipcode",
    ).geocode_a_dataframe(df)
    return df


def usace_docks(df: pd.DataFrame):
    df = df.loc[
        (df.state == "NY")
        & (df.county_name.isin(["New York", "Kings", "Bronx", "Queens", "Richmond"])),
        :,
    ]
    df = sanitize_df(df)
    return df


def usnps_parks(df: pd.DataFrame):
    df = df[df.state == "NY"]
    df = sanitize_df(df)
    return df


def apply_source_corrections(df: pd.DataFrame) -> pd.DataFrame:
    """Apply manual corrections to a source's own columns.

    These run before geocoding, so a corrected borough or address places the record.
    Corrections to FacDB's columns are applied to the finished table by
    _create_facdb.sql.

    A correction whose old_value no longer matches is recorded in the
    corrections_not_applied column, as JSON of each field's current value, and
    _create_facdb.sql adds it to the corrections_not_applied table.
    """
    corrections = pd.read_csv(
        Path(__file__).parent.parent / "seeds" / "manual_corrections.csv",
        dtype=str,
        keep_default_na=False,
    )
    # A row with no new_value is an open question, not a correction
    corrections = corrections[
        corrections.uid.isin(df.uid)
        & corrections.field.isin(df.columns)
        & (corrections.new_value != "")
    ]
    not_applied: dict[str, dict[str, str]] = {}
    for c in corrections.itertuples():
        row = df.uid == c.uid
        field = str(c.field)
        current = df.loc[row, field].iloc[0]
        current = "" if pd.isna(current) else str(current)
        if current == c.old_value:
            df[field] = df[field].mask(row, c.new_value or None)
            print(f"Applied correction to {c.field} of {c.uid}: {c.new_value!r}")
        else:
            not_applied.setdefault(str(c.uid), {})[field] = current
            print(
                f"Can't apply correction to {c.field} of {c.uid}: "
                f"expected {c.old_value!r}, found {current!r}"
            )
    df["corrections_not_applied"] = pd.Series(
        [
            json.dumps(not_applied[uid]) if uid in not_applied else None
            for uid in df.uid
        ],
        index=df.index,
        dtype=object,
    )
    return df


def dispatch(name: str, df: pd.DataFrame):
    """Dispatch a pipeline defined in this module."""
    pipelines = importlib.import_module(__name__)
    pipeline = getattr(pipelines, name)

    if df.empty:
        raise ValueError(
            f"Source dataset '{name}' is empty — refusing to build. "
            "Check the ingest for this source."
        )

    df["source"] = name  # legacy column. Easier to add here than modify SQL files
    return (
        df.pipe(hash_each_row)
        .pipe(format_field_names)
        .pipe(apply_source_corrections)
        .pipe(pipeline)
    )
