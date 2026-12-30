"""Generated tests for `migrate_digitalocean_key`: any key either maps, is skipped (None), or is
refused with a ValueError, and a mapped key lands in the publishing layout with the rest of the
key unchanged."""

from hypothesis import given
from hypothesis import strategies as st

from dcpy.lifecycle.stores.models import (
    DIGITALOCEAN_PRODUCT_PREFIXES,
    LAYOUT,
    DraftKey,
    PublishKey,
    migrate_digitalocean_key,
)

# a folder name: anything but a slash, including the empty name of `a//b`
segment = st.text(st.characters(exclude_characters="/"), max_size=6)
named = segment.filter(bool)
prefixes = st.one_of(st.sampled_from(sorted(DIGITALOCEAN_PRODUCT_PREFIXES)), named)
versions = named.filter(lambda v: v != "latest")
rests = st.lists(segment, max_size=4)


@given(st.one_of(st.text(max_size=40), st.lists(segment, max_size=6).map("/".join)))
def test_any_key_maps_skips_or_is_refused(key):
    try:
        mapped = migrate_digitalocean_key(key)
    except ValueError:
        return
    assert mapped is None or isinstance(mapped, str)


@given(prefixes, versions, rests)
def test_a_published_key_lands_in_published_build(prefix, version, rest):
    key = "/".join([prefix, "publish", version, *rest])
    product = DIGITALOCEAN_PRODUCT_PREFIXES.get(prefix, prefix)
    root = LAYOUT.files_path(PublishKey(product, version))
    assert root == f"{product}/{version}/published/build"
    assert migrate_digitalocean_key(key) == "/".join([root, *rest])


@given(prefixes, versions, named, rests)
def test_a_draft_key_lands_in_its_revision(prefix, version, revision, rest):
    key = "/".join([prefix, "draft", version, revision, *rest])
    product = DIGITALOCEAN_PRODUCT_PREFIXES.get(prefix, prefix)
    root = LAYOUT.files_path(DraftKey(product, version, revision))
    assert root == f"{product}/{version}/draft/{revision}/build"
    assert migrate_digitalocean_key(key) == "/".join([root, *rest])


@given(segment, st.sampled_from(["publish", "draft"]), rests)
def test_latest_folders_are_skipped(prefix, folder, rest):
    assert migrate_digitalocean_key("/".join([prefix, folder, "latest", *rest])) is None


@given(segment, st.sampled_from(["build", "plan"]), rests)
def test_builds_and_plans_are_skipped(prefix, folder, rest):
    assert migrate_digitalocean_key("/".join([prefix, folder, *rest])) is None


@given(prefixes, versions, named, rests)
def test_distinct_keys_never_collide(prefix, version, revision, rest):
    """A version's published and draft files, and two of its revisions, land apart."""
    published = migrate_digitalocean_key("/".join([prefix, "publish", version, *rest]))
    draft = migrate_digitalocean_key(
        "/".join([prefix, "draft", version, revision, *rest])
    )
    other = migrate_digitalocean_key(
        "/".join([prefix, "draft", version, revision + "x", *rest])
    )
    assert len({published, draft, other}) == 3
