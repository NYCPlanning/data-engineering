"""The published grid, per apps/dagster/SPEC.md: the `published_grid` job adds each product's
grid (dcpy.lifecycle.product_versions.grid: its versions from the first published one through
today's, plus its cadence's `ahead`) as partitions of `<product>/published`, and only ever adds.

template declares `version_scheme: date` and `cadence: quarterly`. The tests publish nothing:
they write a published version's marker (24Q3) straight to the publishing bucket, and run the
job against a copy of the product metadata whose template cadence sets `ahead`. A patch (24Q3.1)
isn't on the grid: the `builds_mirror` sensor adds its partition when it's published, and the
grid job keeps it."""

import time
from datetime import date

import pytest
from conftest import DAGSTER_DIR, RUNNER, Stack

PRODUCT = "template"
PUBLISHING = "edm-publishing"
FIRST = (2024, 3)  # 24Q3, the version the marker publishes
PARTITIONS_DEF = f"{PRODUCT}__published"
METADATA = "/tmp/grid-metadata"
PATCH = "24Q3.1"
# Seconds to wait for the mirror sensor (every 5s in the stack, a batch of products a tick).
MIRROR_TIMEOUT = 180


def _quarters(through: tuple[int, int]) -> list[str]:
    """24Q3 .. `through` (year, quarter)."""
    year, quarter = FIRST
    found = []
    while (year, quarter) <= through:
        found.append(f"{year % 100:02d}Q{quarter}")
        year, quarter = (year + 1, 1) if quarter == 4 else (year, quarter + 1)
    return found


def _expected(ahead: int) -> list[str]:
    """24Q3 through today's quarter, plus `ahead`."""
    today = date.today()
    index = today.year * 4 + (today.month - 1) // 3 + ahead
    return _quarters((index // 4, index % 4 + 1))


def _partitions(stack: Stack) -> list[str]:
    rows = stack.sql(
        "dagster",
        "select partition from dynamic_partitions "
        f"where partitions_def_name = '{PARTITIONS_DEF}' order by id",
    )
    return [r[0] for r in rows]


def _run_grid(stack: Stack, ahead: int) -> None:
    """Run published_grid against the product metadata, with template's `ahead` set."""
    stack.exec(
        RUNNER, "sh", "-c",
        f"rm -rf {METADATA} && cp -r /app/data-engineering/product-metadata {METADATA} && "
        "sed -i 's/^cadence: quarterly$/cadence: {per_year: 4, ahead: "
        f"{ahead}}}/' {METADATA}/products/{PRODUCT}/metadata.yml && "
        f"grep -q 'ahead: {ahead}' {METADATA}/products/{PRODUCT}/metadata.yml",
    )  # fmt: skip
    stack.run(
        "exec", "-T", "-w", DAGSTER_DIR, "-e", f"PRODUCT_METADATA_REPO_PATH={METADATA}",
        RUNNER, "dagster", "job", "execute", "-m", "definitions", "-a", "defs",
        "-j", "published_grid",
    )  # fmt: skip


@pytest.fixture
def published_24q3(stack: Stack):
    """template has one published version, 24Q3, and no published partitions."""
    stack.clear_blob(PUBLISHING, f"{PRODUCT}/")
    stack.put_blob(
        PUBLISHING, f"{PRODUCT}/24Q3/published/build/build_metadata.json", "{}"
    )
    stack.sql(
        "dagster",
        f"delete from dynamic_partitions where partitions_def_name = '{PARTITIONS_DEF}'",
    )
    yield stack
    stack.clear_blob(PUBLISHING, f"{PRODUCT}/")
    stack.exec(RUNNER, "rm", "-rf", METADATA)


def test_grid_adds_and_only_adds(published_24q3: Stack):
    stack = published_24q3

    _run_grid(stack, ahead=1)
    once = _partitions(stack)
    assert sorted(once) == sorted(_expected(1))

    # a second run adds nothing
    _run_grid(stack, ahead=1)
    assert _partitions(stack) == once

    # more ahead adds the next ones
    _run_grid(stack, ahead=3)
    more = _partitions(stack)
    assert sorted(more) == sorted(_expected(3))
    assert set(once) < set(more)

    # less ahead removes nothing
    _run_grid(stack, ahead=1)
    assert _partitions(stack) == more


@pytest.fixture
def published_patch(published_24q3: Stack):
    """template has 24Q3 and its patch 24Q3.1 published, neither reported yet."""
    stack = published_24q3
    stack.dagster("asset", "wipe", "--noprompt", f"{PRODUCT}/published")
    stack.put_blob(
        PUBLISHING, f"{PRODUCT}/{PATCH}/published/build/build_metadata.json", "{}"
    )
    return stack


def test_mirrored_patch_is_kept_and_not_generated(published_patch: Stack):
    stack = published_patch

    # the mirror sensor adds the published patch's partition
    deadline = time.time() + MIRROR_TIMEOUT
    while time.time() < deadline and PATCH not in _partitions(stack):
        time.sleep(5)
    assert PATCH in _partitions(stack)

    # the grid adds no patch and removes none, on every run
    _run_grid(stack, ahead=1)
    assert sorted(_partitions(stack)) == sorted([*_expected(1), PATCH])
    _run_grid(stack, ahead=2)
    assert sorted(_partitions(stack)) == sorted([*_expected(2), PATCH])
