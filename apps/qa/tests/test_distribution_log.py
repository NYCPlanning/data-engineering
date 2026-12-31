from datetime import datetime, timezone

from dcpy.lifecycle.launch.runs import Run
from dcpy.lifecycle.stores.packages import Receipt
from pages.distribution_log import helpers


def test_receipts_frame():
    r = Receipt(
        product="colp",
        version="24c",
        dataset="colp",
        destination_id="socrata",
        destination_type="open_data",
        pushed_at=datetime(2026, 12, 16, tzinfo=timezone.utc),
        package="colp/24c/packages/colp",
        files=[],
        publish=False,
        metadata_only=False,
    )
    df = helpers.receipts_frame([r])
    assert list(df.columns) == helpers.RECEIPT_COLUMNS
    assert df.iloc[0]["destination"] == "socrata (open_data)"
    assert df.iloc[0]["outcome"] == "pushed"


def test_runs_frame_keeps_the_runs_tags_and_times():
    run = Run(
        run_id="abc",
        job="distribute",
        status="succeeded",
        url="http://dagster/runs/abc",
        tags={"product": "colp", "request_hash": "h", "dagster/user": "me"},
        created=1_800_000_000.0,
        ended=None,
    )
    df = helpers.runs_frame([run])
    row = df.iloc[0]
    assert (row["product"], row["tags"]) == ("colp", "dagster/user=me")
    assert row["started"].year == 2027 and row["ended"] is not None
    assert helpers.runs_frame([]).empty
