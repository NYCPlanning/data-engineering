import json
from pathlib import Path

import pytest
from pydantic import ValidationError

from dcpy.lifecycle.launch import (
    BuildRequest,
    DistributeRequest,
    IngestRequest,
    PublishRequest,
    json_schemas,
)

SCHEMAS_SNAPSHOT = Path(__file__).parent / "resources" / "schemas.json"


def test_ingest_overwrite_requires_version():
    with pytest.raises(ValidationError, match="overwrite requires an explicit version"):
        IngestRequest(template="dcp_mappluto", overwrite=True)
    assert IngestRequest(template="dcp_mappluto", version="25v1", overwrite=True)


def test_ingest_source_version_requires_version():
    with pytest.raises(ValidationError, match="source_version requires a version"):
        IngestRequest(template="dcp_cb2020", source_version="2026d")
    request = IngestRequest(
        template="dcp_cb2020", version="26d", source_version="2026d"
    )
    assert (request.version, request.source_version) == ("26d", "2026d")


def test_ingest_defaults():
    request = IngestRequest(template="dcp_mappluto")
    assert request.version is None
    assert not (request.overwrite or request.push)


def test_build_git_ref_not_supported():
    with pytest.raises(ValidationError, match="git_ref is not supported yet"):
        BuildRequest(product="template", git_ref="main")
    assert BuildRequest(product="template").recipe_file == "recipe"


def test_build_from_build_takes_its_version():
    request = BuildRequest(product="template", from_build="20261223T0930-24Q3")
    assert request.version == "24Q3"
    # the version repeated is the same request
    assert request == BuildRequest(
        product="template", from_build="20261223T0930-24Q3", version="24Q3"
    )
    assert BuildRequest(product="template").from_build is None


def test_build_from_build_rejects():
    with pytest.raises(ValidationError, match="should be '{timestamp}-{version}'"):
        BuildRequest(product="template", from_build="24Q3")
    with pytest.raises(ValidationError, match="is version 24Q3, not 24Q4"):
        BuildRequest(
            product="template", from_build="20261223T0930-24Q3", version="24Q4"
        )
    with pytest.raises(ValidationError, match="leave config empty"):
        BuildRequest(
            product="template", from_build="20261223T0930-24Q3", config={"fix": True}
        )


def test_publish_rejects_acl_and_bad_revision():
    # Nothing is published public any more, so acl isn't a field.
    with pytest.raises(ValidationError):
        PublishRequest(product="template", version="2025", acl="private")
    with pytest.raises(ValidationError):
        PublishRequest(product="template", version="2025", draft_revision_num=0)


def test_requests_reject_unknown_fields():
    with pytest.raises(ValidationError):
        DistributeRequest(product="pluto", destinations=["socrata"])
    with pytest.raises(ValidationError):
        DistributeRequest(product="pluto", source="bytes")


def test_json_schemas_match_snapshot():
    """The schemas are a contract with the forms built from them. Changing one is deliberate:
    regenerate the snapshot with
    `python -m dcpy lifecycle launch schema > python/lifecycle/test/launch/resources/schemas.json`
    """
    assert json_schemas() == json.loads(SCHEMAS_SNAPSHOT.read_text())
