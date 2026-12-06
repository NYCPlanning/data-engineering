import re
from pathlib import Path

import requests

from dcpy.connectors.checks import root_url
from dcpy.connectors.registry import Pull
from dcpy.utils.logging import logger

SOURCE_URL = "https://www.nycenet.edu/PublicApps/LCGMS.aspx"
DOWNLOAD_BUTTON = "ctl00$ContentPlaceHolder1$LCGMSDataDownload$Button1"


def _download() -> bytes:
    """Click the page's "Downloadable School Data" link: an ASP.NET postback.

    The postback has to carry the page's own hidden form fields (__VIEWSTATE and
    the rest). They change over time, so they're read from a fresh page load
    rather than saved.
    """
    session = requests.Session()
    session.headers["User-Agent"] = "Mozilla/5.0"

    page = session.get(SOURCE_URL, timeout=60)
    page.raise_for_status()
    form = dict(
        re.findall(
            r'<input type="hidden" name="([^"]+)" id="[^"]*" value="([^"]*)"', page.text
        )
    )
    form["__EVENTTARGET"] = DOWNLOAD_BUTTON

    response = session.post(SOURCE_URL, data=form, timeout=300)
    response.raise_for_status()
    # A rejected postback returns the page again with a 200, not the spreadsheet
    if "attachment" not in response.headers.get("content-disposition", ""):
        raise ValueError(
            f"{SOURCE_URL} didn't return the LCGMS spreadsheet "
            f"(content-type {response.headers.get('content-type')}). "
            f"Check that the download link is still {DOWNLOAD_BUTTON}."
        )
    return response.content


class DOELCGMSConnector(Pull):
    conn_type: str = "doe_lcgms"
    CHECK_URLS = (root_url(SOURCE_URL),)
    # the "xls" is an html table, read with the html file format
    filename: str = "LCGMS_SchoolData.xls"

    def pull(self, key: str, destination_path: Path, **kwargs) -> dict:
        filepath = destination_path / self.filename
        logger.info(f"Saving LCGMS school data to {filepath}")
        filepath.write_bytes(_download())
        return {"path": filepath}
