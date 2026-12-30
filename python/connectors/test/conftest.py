import json
import os
import sys
from pathlib import Path

import pytest

# Must be set before dcpy.configuration is imported anywhere in this test run: it
# otherwise defaults BUILD_ENGINE_SCHEMA to the sanitized git branch name, which makes
# any test that reaches the build-schema fallback pass or fail depending on the branch
# it runs on.
os.environ["RECIPES_BUCKET"] = "test-recipes"
os.environ["PUBLISHING_BUCKET"] = "test-publishing"
os.environ["BUILD_ENGINE_SCHEMA"] = "unit_tests"

TEST_RESOURCES_PATH = Path(__file__).parent / "resources"

TEST_BUCKET = "test-bucket"
RECIPES_BUCKET = "test-recipes"
PUBLISHING_BUCKET = "test-publishing"
TEST_BUCKETS = [TEST_BUCKET, RECIPES_BUCKET, PUBLISHING_BUCKET]

# package_and_distribute is a test-support module (path constants), not part of the
# dcpy namespace - it lives alongside this conftest rather than being importable as a
# proper dependency, so it needs its own directory on sys.path.
sys.path.insert(0, str(TEST_RESOURCES_PATH))


@pytest.fixture(scope="session", autouse=True)
def ensure_no_callouts():
    import socket

    # botocore lazily imports urllib3.contrib.socks (-> PySocks) the first time a
    # boto3 client is constructed, to register SOCKS proxy support - if that first
    # happens after socket.socket is replaced below, PySocks' `class
    # _BaseSocket(socket.socket)` tries to subclass a plain function and crashes.
    # Pre-importing here (while socket.socket is still the real class) caches it in
    # sys.modules, so any later import elsewhere is a no-op. Only surfaces when this
    # package's tests run in isolation (own pytest process, nothing else has already
    # triggered the import first).
    try:
        import socks  # noqa: F401
    except ImportError:
        pass

    def guard(*args, **kwargs):
        raise Exception("No internet allowed in the unit tests!")

    socket.socket = guard


@pytest.fixture(scope="function")
def aws_credentials():
    """Mocked AWS Credentials for moto."""
    # Where moto intercepts. Region pinned so a local nyc3 config doesn't leak in.
    os.environ["AWS_S3_ENDPOINT"] = "https://s3.amazonaws.com"
    os.environ["AWS_DEFAULT_REGION"] = "us-east-1"
    os.environ.pop("DCPY_S3_ENDPOINT_DENYLIST", None)
    os.environ["AWS_ACCESS_KEY_ID"] = "testing"
    os.environ["AWS_SECRET_ACCESS_KEY"] = "testing"


@pytest.fixture(scope="function")
def create_buckets(aws_credentials):
    """Creates a test S3 bucket."""
    from moto import mock_aws

    from dcpy.utils import s3

    with mock_aws():
        for bucket in TEST_BUCKETS:
            s3.client().create_bucket(Bucket=bucket)
        yield  ## the yield within the mock_aws() is key to persisting the mocked session


class MockResponse:
    def __init__(self, content: bytes):
        self.content = content

    def json(self):
        return json.loads(self.content)

    def iter_content(self, chunk_size: int = 1):
        for start in range(0, len(self.content), chunk_size):
            yield self.content[start : start + chunk_size]

    def raise_for_status(self):
        pass


def mock_request_get(
    url: str,
    headers=None,
    auth=None,
    params: dict | None = None,
    timeout=None,
    stream: bool = False,
) -> MockResponse:
    """
    Mocks calls to request.get

    To use, annotate test with
    @mock.patch("requests.get", side_effect=mock_request_get)
    If you do this, the first argument of the test MUST be a sort of "dummy" variable. This is
    meant more for if the mocked variable is a Class than a function. But if you attempt to use
    a fixture as the first argument to a function with this annotation, it will not actually be accessed.

    To use, add a new path and filename to the `test_files` dictionary and add the appropriate file
    (containing a plain string response) to resources/mocked_responses
    """

    test_files = {
        "https://www.bklynlibrary.org/locations/json": "bpl_libraries.json",
        "https://data.cityofnewyork.us/api/v3/views/w7w3-xahh/export.csv": "dca_operatingbusinesses.csv",
        "https://s-media.nyc.gov/agencies/dcp/assets/files/zip/data-tools/bytes/pad_24a.zip": "pad_24a.zip",
        "https://health.data.ny.gov/api/v3/views/izta-vnpq/export.csv": "nysdoh_nursinghomes.csv",
        "https://data.cityofnewyork.us/api/views/w7w3-xahh.json": "dca_operatingbusinesses_metadata.json",
        "https://services.arcgis.com/1xFZPtKn1wKC6POA/ArcGIS/rest/services/National_Register_Building_Listings/FeatureServer": "arcfs_metadata.json",
        "https://services.arcgis.com/1xFZPtKn1wKC6POA/ArcGIS/rest/services/National_Register_Building_Listings_Zero/FeatureServer": "arcfs_metadata_no_layers.json",
        "https://services.arcgis.com/1xFZPtKn1wKC6POA/ArcGIS/rest/services/National_Register_Building_Listings_Multiple/FeatureServer": "arcfs_metadata_multiple_layers.json",
        "https://services.arcgis.com/1xFZPtKn1wKC6POA/ArcGIS/rest/services/National_Register_Building_Listings/FeatureServer/13": "arcfs_layer_metadata.json",
    }

    error_urls = [
        "https://services.arcgis.com/1xFZPtKn1wKC6POA/ArcGIS/rest/services/error/FeatureServer",
        "https://services.arcgis.com/1xFZPtKn1wKC6POA/ArcGIS/rest/services/error/FeatureServer/13",
    ]

    if url in test_files:
        with open(
            TEST_RESOURCES_PATH / "mocked_responses" / test_files[url], "rb"
        ) as file:
            return MockResponse(file.read())
    elif url in error_urls:
        return MockResponse(b'{"error": "fake api error"}')

    raise Exception(f"Url {url} has not been configured with test data")
