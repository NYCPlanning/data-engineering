"""Generated tests for the launch request models: a valid request survives a trip through JSON
unchanged, its JSON matches the model's JSON schema (what a web form is built from), and its
request hash doesn't depend on how it was written down."""

import json

import jsonschema
from hypothesis import assume, given
from hypothesis import strategies as st
from pydantic import ValidationError

from dcpy.lifecycle.launch import REQUESTS, request_hash, validate

names = st.text(min_size=1, max_size=12)
maybe_names = st.one_of(st.none(), st.text(max_size=12))
name_lists = st.lists(names, max_size=3)
config_values = st.one_of(
    st.booleans(),
    st.integers(-(2**40), 2**40),
    st.floats(allow_nan=False, allow_infinity=False),
    st.text(max_size=8),
)

# each job's fields, any of them left out (the model's default)
FIELDS = {
    "ingest": (
        {"template": names},
        {
            "version": maybe_names,
            "source_version": maybe_names,
            "overwrite": st.booleans(),
            "mode": maybe_names,
            "push": st.booleans(),
            "output_csv": st.booleans(),
        },
    ),
    "build": (
        {"product": names},
        {
            "version": maybe_names,
            "recipe_file": names,
            "config": st.dictionaries(names, config_values, max_size=3),
        },
    ),
    "promote": (
        {"product": names, "build_id": names},
        {"summary": st.text(max_size=50)},
    ),
    "publish": (
        {"product": names, "version": names},
        {
            "draft_revision_num": st.one_of(st.none(), st.integers(1, 10**6)),
            "is_patch": st.booleans(),
        },
    ),
    "distribute": (
        {"product": names, "source": names},
        {
            "version": maybe_names,
            "destination_ids": name_lists,
            "datasets": name_lists,
            "destination_tags": name_lists,
            "destination_types": name_lists,
            "publish": st.booleans(),
            "metadata_only": st.booleans(),
            "validate_dataset_files": st.booleans(),
            "dry_run": st.booleans(),
        },
    ),
}


@st.composite
def requests(draw, jobs=tuple(FIELDS)):
    """(job, request dict) that its model accepts."""
    job = draw(st.sampled_from(jobs))
    required, optional = FIELDS[job]
    data = draw(st.fixed_dictionaries(required, optional=optional))
    try:
        REQUESTS[job].model_validate(data)
    except ValidationError:
        assume(False)
    return job, data


@given(requests())
def test_a_request_round_trips_through_json(case):
    job, data = case
    model = REQUESTS[job].model_validate(data)
    sent = json.dumps(model.model_dump(mode="json"))
    assert REQUESTS[job].model_validate_json(sent) == model
    assert REQUESTS[job].model_validate(json.loads(sent)) == model


@given(requests())
def test_a_request_matches_its_json_schema(case):
    job, data = case
    dumped = REQUESTS[job].model_validate(data).model_dump(mode="json")
    jsonschema.validate(dumped, REQUESTS[job].model_json_schema())
    # what the launcher was given, defaults left out, too
    jsonschema.validate(data, REQUESTS[job].model_json_schema())


# A build's config is checked against its recipe, so the hash is tested without one.
@given(requests(tuple(j for j in FIELDS if j != "build")))
def test_the_request_hash_ignores_how_it_was_written(case):
    job, data = case
    model = validate(job, data)
    full = model.model_dump(mode="json")
    minimal = model.model_dump(mode="json", exclude_defaults=True)
    assert request_hash(job, data) == request_hash(job, full)
    assert request_hash(job, data) == request_hash(job, minimal)
    assert request_hash(job, data) == request_hash(job, model)
