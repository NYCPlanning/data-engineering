import streamlit as st


class HnumFixesReport:
    def __init__(self, data):
        self.hnum_fixes = data["ipis_hnum_fixes"]

    def __call__(self):
        st.subheader("House Number Fixes")
        st.markdown(
            """
            House numbers from IPIS that the build changed. **Recovered** rows had
            a house number that Excel turned into a date (e.g. "10-46" became "Oct-46"),
            so the build took the number from ALTERNATE ADDRESS instead. **Blanked**
            rows had a value that isn't a house number (e.g. "PIER", "O"), so HNUM is left empty.
            """
        )
        if self.hnum_fixes is None:
            st.info("No house number fixes table for this build.")
            return
        if self.hnum_fixes.empty:
            st.info("No house numbers were changed in this build.")
            return
        counts = self.hnum_fixes["action"].value_counts()
        st.write(
            f"{counts.get('recovered', 0)} recovered, {counts.get('blanked', 0)} blanked"
        )
        st.dataframe(self.hnum_fixes.drop(columns=["uid"]), hide_index=True)
