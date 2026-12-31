import pandas as pd

from dcpy.lifecycle.distribute import receipt_log
from dcpy.lifecycle.launch.runs import Run
from dcpy.lifecycle.stores.packages import Receipt

RECEIPT_COLUMNS = [
    "pushed_at",
    "product",
    "dataset",
    "destination",
    "version",
    "published",
    "outcome",
]
RUN_COLUMNS = [
    "started",
    "ended",
    "status",
    "product",
    "tags",
    "run",
]


def receipts_frame(receipts: list[Receipt]) -> pd.DataFrame:
    rows = [
        {
            "pushed_at": r.pushed_at,
            "product": r.product,
            "dataset": r.dataset,
            "destination": f"{r.destination_id} ({r.destination_type})",
            "version": r.version,
            "published": r.publish,
            "outcome": r.result_summary or "pushed",
        }
        for r in receipts
    ]
    return pd.DataFrame(rows, columns=RECEIPT_COLUMNS)


def _time(epoch: float | None):
    return pd.to_datetime(epoch, unit="s", utc=True) if epoch else pd.NaT


def runs_frame(runs: list[Run]) -> pd.DataFrame:
    rows = [
        {
            "started": _time(r.created),
            "ended": _time(r.ended),
            "status": str(r.status),
            "product": r.tags.get("product", ""),
            "tags": ", ".join(
                f"{k}={v}"
                for k, v in sorted(r.tags.items())
                if k not in ("product", "request_hash")
            ),
            "run": r.url,
        }
        for r in runs
    ]
    return pd.DataFrame(rows, columns=RUN_COLUMNS)


def load_receipts(limit: int = 100) -> list[Receipt]:
    from dcpy.lifecycle import product_metadata

    names = list(product_metadata.load().metadata.products)
    return receipt_log.recent_receipts(names, limit=limit)
