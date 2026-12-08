"""Launch the `ingest` job on the local stack and wait for it: launch.py, with flags for the
ingest request.

    python apps/stack/launch_ingest.py bpl_libraries_inbox_test --version 20261201
    python apps/stack/launch_ingest.py dcp_cb2020 --version 26d --source-version 2026d
    python apps/stack/launch_ingest.py dpr_parksproperties     # version from the source

Pushes unless --no-push. Needs the repo's venv.
"""

import argparse

from launch import STACK_URL, launch_and_wait


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("template")
    parser.add_argument("--version", help="Archive version. Blank: from the source.")
    parser.add_argument(
        "--source-version", help="The source's name for the version, if it differs"
    )
    parser.add_argument("--overwrite", action="store_true")
    parser.add_argument("--no-push", action="store_true")
    parser.add_argument("--url", default=STACK_URL)
    parser.add_argument("--timeout", type=int, default=1800)
    args = parser.parse_args()

    request = {
        "template": args.template,
        "version": args.version,
        "source_version": args.source_version,
        "overwrite": args.overwrite,
        "push": not args.no_push,
    }
    launch_and_wait("ingest", request, args.url, args.timeout)


if __name__ == "__main__":
    main()
