from pathlib import Path

import typer

from dcpy.configuration import INGEST_DEF_DIR
from dcpy.lifecycle.ingest.run import IngestResult, ingest
from dcpy.lifecycle.launch import IngestRequest


def run(
    dataset_id: str = typer.Argument(),
    version: str = typer.Option(
        None,
        "-v",
        "--version",
        help="Version of dataset being archived",
    ),
    source_version: str = typer.Option(
        None,
        "--source-version",
        help="Version as the source names it, for the template's {{ version }}. Default: --version",
    ),
    mode: str = typer.Option(None, "-m", "--mode", help="Preprocessing mode"),
    push_to_s3: bool = typer.Option(False, "--push-to-s3", "-s"),
    csv: bool = typer.Option(
        False, "-c", "--csv", help="Output csv locally as well as parquet"
    ),
    overwrite: bool = typer.Option(
        False,
        "--overwrite",
        help="Overwrite the archived version instead of failing. Requires --version",
    ),
):
    if INGEST_DEF_DIR is None:
        raise KeyError("Missing required env variable: 'TEMPLATE_DIR'")

    run_request(
        IngestRequest(
            template=dataset_id,
            version=version,
            source_version=source_version,
            overwrite=overwrite,
            mode=mode,
            push=push_to_s3,
            output_csv=csv,
        )
    )


def run_request(
    request: IngestRequest, *, staging_dir: Path | None = None
) -> IngestResult:
    """Ingest the request. Without a staging_dir, it stages in a new dir of its own, so runs at
    the same time on one machine don't share (or remove) each other's."""
    return ingest(
        request.template,
        request.version,
        source_version=request.source_version,
        staging_dir=staging_dir,
        mode=request.mode,
        push=request.push,
        output_csv=request.output_csv,
        overwrite_okay=request.overwrite,
    )
