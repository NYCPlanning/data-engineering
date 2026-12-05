from enum import StrEnum

from pydantic import BaseModel


class Server(StrEnum):
    dcp = "dcp"
    hdr = "hdr"
    nyc_dep = "nyc_dep"
    nps = "nps"
    nyc_maphub = "nyc_maphub"
    nysdec = "nysdec"
    nys_parks = "nys_parks"
    usace = "usace"
    us_fws = "us_fws"


servers = {
    "dcp": {"id": "GfwWNkhOj9bNBqoJ", "subdomain": "services5"},
    # HDR, the MTA's engineering consultant, publishes the Interborough Express (IBX) design layers
    "hdr": {"id": "04HiymDgLlsbhaV4"},
    "nps": {"id": "fBc8EJBxQRMcHlei", "subdomain": "services1"},
    "nyc_dep": {"id": "at3rDjch5X7i9Bag"},
    "nyc_maphub": {"id": "yG5s3afENB5iO9fj", "subdomain": "services6"},
    "nysdec": {"id": "DZHaqZm9cxOD4CWM", "subdomain": "services6"},
    "nys_parks": {"id": "1xFZPtKn1wKC6POA"},
    # U.S. Army Corps of Engineers
    "usace": {"id": "n1YM8pTrFmm7L4hs", "subdomain": "services7"},
    "us_fws": {"id": "QVENGdaPbd4LUkLV"},
}


def services_url(server: Server | str) -> str:
    """The root of a server's REST services directory."""
    subdomain = servers[server].get("subdomain", "services")
    return (
        f"https://{subdomain}.arcgis.com/{servers[server]['id']}/ArcGIS/rest/services"
    )


class FeatureServer(BaseModel, extra="forbid"):
    server: Server
    name: str

    @property
    def url(self) -> str:
        return f"{services_url(self.server)}/{self.name}/FeatureServer"


class FeatureServerLayer(BaseModel, extra="forbid"):
    server: Server
    name: str
    layer_name: str
    layer_id: int

    @property
    def feature_server(self) -> FeatureServer:
        return FeatureServer(server=self.server, name=self.name)

    @property
    def url(self) -> str:
        return f"{self.feature_server.url}/{self.layer_id}"

    @property
    def layer_label(self) -> str:
        return f"{self.layer_name} ({self.layer_id})"
