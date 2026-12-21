import pandas as pd
import streamlit as st


class GeoFallbackReport:
    def __init__(self, data):
        self.geo_fallback = data["geo_fallback"]
        self.ipis_unmapped = data["ipis_unmapped"]

    def __call__(self):
        st.subheader("Records Placed Without a Geosupport BBL Match")
        st.markdown(
            """
            When Geosupport can't geocode an IPIS BBL (usually TAX LOT NOT FOUND for a
            retired or merged lot), the build looks for a current lot using the IPIS
            address first, then the DCAS x/y, then a lot near the middle of the record's
            tax block (less precise). The record is placed at PLUTO's point for that lot.
            Records where none of these work have no location and are left out of COLP.
            """
        )
        if self.geo_fallback is None:
            st.info("No geo_fallback table for this version.")
        else:
            self.display_fallback()
        self.display_unmapped()

    def display_fallback(self):
        df = self.geo_fallback
        st.markdown("#### Records by fallback source")
        st.write(df["fallback_source"].value_counts().rename("records"))

        both = df[df["address_bbl"].notna() & df["dcas_xy_bbl"].notna()]
        disagree = both[both["address_bbl"] != both["dcas_xy_bbl"]]
        st.markdown(
            f"Address and DCAS x/y both found a lot for {len(both)} records. "
            f"They picked different lots for {len(disagree)}."
        )
        if not disagree.empty:
            st.markdown("#### Address lot and DCAS x/y lot disagree")
            st.write(disagree)

        st.markdown("#### All records placed by a fallback")
        st.write(df)

        points = df[["latitude", "longitude"]].apply(pd.to_numeric, errors="coerce")
        st.map(points.dropna())

    def display_unmapped(self):
        st.markdown("#### Records left out (no location)")
        if self.ipis_unmapped is None:
            st.info("No ipis_unmapped table for this version.")
        elif self.ipis_unmapped.empty:
            st.info("Every record has a location.")
        else:
            st.write(self.ipis_unmapped)
