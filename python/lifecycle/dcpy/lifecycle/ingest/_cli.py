from pathlib import Path

import typer

from dcpy.configuration import INGEST_DEF_DIR
from dcpy.lifecycle.ingest import run, validate
from dcpy.lifecycle.launch import IngestRequest
from dcpy.utils.logging import logger

app = typer.Typer(add_completion=False)


@app.command("ingest")
def _cli_wrapper_run(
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
    push: bool = typer.Option(False, "--push", "-p"),
    csv: bool = typer.Option(
        False, "-c", "--csv", help="Output csv locally as well as parquet"
    ),
    local_file_path: Path = typer.Option(
        None,
        "--local-file-path",
        "-f",
        help="Use local file path as source, overriding source in definition",
    ),
    definition_dir: Path = typer.Option(
        INGEST_DEF_DIR,
        "--definition-dir",
        "-d",
        help="Local path to folder with definitions. Overrides `TEMPLATE_DIR` env variable.",
    ),
    overwrite: bool = typer.Option(
        False,
        "--overwrite",
        help="If existing version found, overwrite. This should be phased out, but is needed to support ZTL workflow",
    ),
    datasets_filter: list[str] = typer.Option(
        None,
        "--datasets",
        "-D",
        help="Specific datasets to ingest within a source-centric definition",
    ),
):
    run.ingest(
        IngestRequest(
            template=dataset_id,
            version=version,
            source_version=source_version,
            overwrite=overwrite,
            mode=mode,
            push=push,
            output_csv=csv,
        ),
        local_file_path=local_file_path,
        definition_dir=definition_dir,
        datasets=datasets_filter,
    )


@app.command("process_archived_datasource")
def _cli_process_archived_datasource(
    dataset_id: str = typer.Argument(),
    timestamp: str = typer.Option(
        None,
        "-t",
        "--timestamp",
        help="Timestamp version of the archived datasource. Defaults to the most recently archived",
    ),
    mode: str | None = typer.Option(None, "-m", "--mode", help="Preprocessing mode"),
    csv: bool = typer.Option(
        False, "-c", "--csv", help="Output csv locally as well as parquet"
    ),
    push: bool = typer.Option(False, "--push", "-p"),
    overwrite: bool = typer.Option(
        False,
        "--overwrite",
        help="If existing version found, overwrite. This should be phased out, but is needed to support ZTL workflow",
    ),
):
    # The archive names the version, so overwrite needs none here (the request's model does).
    run.process_archived_datasource(
        IngestRequest.model_validate(
            {"template": dataset_id, "mode": mode, "push": push, "output_csv": csv}
        ).model_copy(update={"overwrite": overwrite}),
        timestamp=timestamp,
    )


@app.command("validate_definitions")
def _cli_wrapper_validate(
    path: Path = typer.Argument(
        help="Path to definition file or folder containing definition files to validate",
    ),
):
    """Validate definition file(s)."""
    if path.is_file():
        errors: dict = validate.find_definition_file_validation_errors(
            path.stem, path.parent
        )
    else:
        errors = validate.find_definition_folder_validation_errors(path)
    if errors:
        for file in errors:
            logger.error(f"Error(s) in definition {file}:\n{errors[file]}")
        raise typer.Exit(1)
    typer.echo("✓ Definition(s) validated, no errors found")
