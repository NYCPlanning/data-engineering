"""Launch a product job (build, promote, publish, distribute) on the local stack through the
webserver's GraphQL API, and wait for it.

    python apps/stack/launch.py build '{"product": "template"}'
    python apps/stack/launch.py promote '{"product": "template", "build_id": "20261207T1432-24Q3"}'
    python apps/stack/launch.py publish '{"product": "template", "version": "24Q3"}'
    python apps/stack/launch.py distribute '{"product": "template", "source": "published",
        "version": "24Q3", "destination_ids": ["stack_blob", "stack_sftp"]}'

The request is dcpy's launch request for the job, as JSON (`dcpy lifecycle launch schema
<job>`), sent as is: the job's config is that one field, `request`, and the job validates it.
Runs are tagged with the request's product. Standard library only.
"""

import argparse
import json
import sys
import time

from launch_ingest import LAUNCH, LOCATION, REPOSITORY, STATUS, TERMINAL, gql

# job -> the op whose config takes the request (apps/dagster/builds/jobs.py)
FIRST_OPS = {
    "build": "plan",
    "promote": "promote_build",
    "publish": "publish_draft",
    "distribute": "distribute_version",
}


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("job", choices=sorted(FIRST_OPS))
    parser.add_argument("request", help="The launch request, as JSON")
    parser.add_argument("--url", default="http://127.0.0.1:3000")
    parser.add_argument("--timeout", type=int, default=3600)
    parser.add_argument(
        "--no-wait", action="store_true", help="Print the run's URL and exit"
    )
    args = parser.parse_args()

    request = json.loads(args.request)
    params = {
        "selector": {
            "repositoryLocationName": LOCATION,
            "repositoryName": REPOSITORY,
            "jobName": args.job,
        },
        "runConfigData": {
            "ops": {FIRST_OPS[args.job]: {"config": {"request": request}}}
        },
        "executionMetadata": {
            "tags": [{"key": "product", "value": request.get("product", "")}]
        },
    }
    launched = gql(args.url, LAUNCH, {"params": params})["launchPipelineExecution"]
    if launched["__typename"] != "LaunchRunSuccess":
        sys.exit(f"launch failed: {launched}")
    run_id = launched["run"]["runId"]
    print(f"run {run_id}: {args.url}/runs/{run_id}", flush=True)
    if args.no_wait:
        return

    deadline = time.time() + args.timeout
    status = None
    while time.time() < deadline:
        status = gql(args.url, STATUS, {"runId": run_id})["runOrError"]["status"]
        if status in TERMINAL:
            break
        time.sleep(5)
    print(f"run {run_id}: {status}")
    sys.exit(0 if status == "SUCCESS" else 1)


if __name__ == "__main__":
    main()
