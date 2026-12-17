"""Launch a job on the local stack, through dcpy's launch helper (dcpy.lifecycle.launch, what
de-tools and `dcpy lifecycle launch run` use) and the run backend dcpy.gde.setup() registers
(Dagster, at --url), and wait for it.

    python apps/stack/launch.py build '{"product": "template"}'
    python apps/stack/launch.py promote '{"product": "template", "build_id": "20261207T1432-24Q3"}'
    python apps/stack/launch.py publish '{"product": "template", "version": "24Q3"}'
    python apps/stack/launch.py package_datasets '{"product": "template", "source": "published",
        "version": "24Q3"}'
    python apps/stack/launch.py distribute '{"product": "template", "version": "24Q3",
        "destination_ids": ["stack_blob", "stack_sftp"]}'
    python apps/stack/launch.py ingest '{"template": "bpl_libraries_inbox_test",
        "version": "20261201", "push": true}'

The request is dcpy's launch request for the job, as JSON (`dcpy lifecycle launch schema <job>`).
The helper validates it, tags the run with its product or template and a hash of the request,
and returns the identical run if one is still queued or running. Needs the repo's venv.
"""

import argparse
import json
import os
import sys

import dcpy.gde
from dcpy.lifecycle import launch
from dcpy.lifecycle.launch import REQUESTS, RunStatus

STACK_URL = "http://127.0.0.1:3000"


def launch_and_wait(
    job: str, request: dict, url: str, timeout: int, wait: bool = True
) -> None:
    dcpy.gde.setup()
    os.environ["DAGSTER_URL"] = url  # the backend reads it on each lookup
    backend = launch.get_backend()
    run = launch.launch(job, request, backend)
    note = " (already queued or running)" if run.existing else ""
    print(f"run {run.run_id}: {run.url}{note}", flush=True)
    if not wait:
        return
    run = backend.wait(run.run_id, timeout=timeout)
    print(f"run {run.run_id}: {run.status}")
    sys.exit(0 if run.status == RunStatus.succeeded else 1)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("job", choices=sorted(REQUESTS))
    parser.add_argument("request", help="The launch request, as JSON")
    parser.add_argument("--url", default=STACK_URL)
    parser.add_argument("--timeout", type=int, default=3600)
    parser.add_argument(
        "--no-wait", action="store_true", help="Print the run's URL and exit"
    )
    args = parser.parse_args()
    launch_and_wait(
        args.job, json.loads(args.request), args.url, args.timeout, not args.no_wait
    )


if __name__ == "__main__":
    main()
