"""Launch the `ingest` job on the local stack through the webserver's GraphQL API, and wait for it.

    python apps/stack/launch_ingest.py bpl_libraries_inbox_test --version 20261201
    python apps/stack/launch_ingest.py dcp_cb2020 --version 26d --source-version 2026d
    python apps/stack/launch_ingest.py dpr_parksproperties     # version from the source

The job's config is one field, `request`: dcpy's IngestRequest as JSON (see
`dcpy lifecycle launch schema ingest`), sent as is; the job validates it. Pushes unless
--no-push. Standard library only.
"""

import argparse
import json
import sys
import time
import urllib.request

LOCATION = "data-engineering"
REPOSITORY = "__repository__"
JOB = "ingest"
OP = "run_ingest"
TERMINAL = {"SUCCESS", "FAILURE", "CANCELED"}

LAUNCH = """
mutation($params: ExecutionParams!) {
  launchPipelineExecution(executionParams: $params) {
    __typename
    ... on LaunchRunSuccess { run { runId } }
    ... on PythonError { message stack }
    ... on RunConfigValidationInvalid { errors { message } }
  }
}
"""

STATUS = "query($runId: ID!) { runOrError(runId: $runId) { ... on Run { status } } }"


def gql(url: str, query: str, variables: dict) -> dict:
    req = urllib.request.Request(
        f"{url}/graphql",
        data=json.dumps({"query": query, "variables": variables}).encode(),
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(req) as resp:
        body = json.load(resp)
    if body.get("errors"):
        sys.exit(f"GraphQL errors: {body['errors']}")
    return body["data"]


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("template")
    parser.add_argument("--version", help="Archive version. Blank: from the source.")
    parser.add_argument(
        "--source-version", help="The source's name for the version, if it differs"
    )
    parser.add_argument("--overwrite", action="store_true")
    parser.add_argument("--no-push", action="store_true")
    parser.add_argument("--url", default="http://127.0.0.1:3000")
    parser.add_argument("--timeout", type=int, default=1800)
    args = parser.parse_args()

    request = {
        "template": args.template,
        "version": args.version,
        "source_version": args.source_version,
        "overwrite": args.overwrite,
        "push": not args.no_push,
    }
    params = {
        "selector": {
            "repositoryLocationName": LOCATION,
            "repositoryName": REPOSITORY,
            "jobName": JOB,
        },
        "runConfigData": {"ops": {OP: {"config": {"request": request}}}},
        "executionMetadata": {"tags": [{"key": "template", "value": args.template}]},
    }
    launched = gql(args.url, LAUNCH, {"params": params})["launchPipelineExecution"]
    if launched["__typename"] != "LaunchRunSuccess":
        sys.exit(f"launch failed: {launched}")
    run_id = launched["run"]["runId"]
    print(f"run {run_id}: {args.url}/runs/{run_id}", flush=True)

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
