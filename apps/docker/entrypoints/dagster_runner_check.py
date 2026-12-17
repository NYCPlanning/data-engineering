"""Checks that the runner's code server answers through its proxy.

`dagster code-server start` is a proxy on port 4000 in front of a spawned API server. When that
server dies (e.g. it missed the proxy's heartbeats under load), the proxy doesn't spawn another,
and `dagster api grpc-health-check` still passes: it only reaches the proxy. Listing the
repositories goes through to the server.

    python dagster_runner_check.py            # once: exit 0 if the server answers, else 1
    python dagster_runner_check.py --watch PID

With --watch, checks every INTERVAL seconds and, once the server has answered or STARTUP seconds
have passed, stops PID (the code server) after FAILURES failures in a row, SIGTERM then SIGKILL, so the
container exits and gets restarted.
"""

import argparse
import os
import signal
import sys
import time

from dagster._grpc.client import DagsterGrpcClient

PORT = 4000
KILL_AFTER = 30  # seconds between SIGTERM and SIGKILL
STARTUP = 600  # seconds the code server has to answer for the first time


def answers() -> bool:
    try:
        DagsterGrpcClient(port=PORT, host="localhost").list_repositories()
        return True
    except Exception as e:
        print(f"code server check failed: {e}", file=sys.stderr)
        return False


def watch(pid: int, interval: int, failures: int) -> None:
    started, answered, failed = time.monotonic(), False, 0
    while True:
        time.sleep(interval)
        if answers():
            answered, failed = True, 0
            continue
        if not answered and time.monotonic() - started < STARTUP:
            continue
        failed += 1
        if failed >= failures:
            print(
                f"code server didn't answer {failed} checks in a row; stopping it",
                file=sys.stderr,
            )
            os.kill(pid, signal.SIGTERM)
            # The code server can ignore SIGTERM once its server process is gone.
            time.sleep(KILL_AFTER)
            try:
                os.kill(pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            return


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--watch", type=int, metavar="PID")
    parser.add_argument("--interval", type=int, default=30)
    parser.add_argument("--failures", type=int, default=4)
    args = parser.parse_args()
    if args.watch:
        watch(args.watch, args.interval, args.failures)
    else:
        sys.exit(0 if answers() else 1)
