"""Minimal interactive RESP client for manual testing (no redis-cli required)."""

from __future__ import annotations

import argparse
import shlex
import sys

from tests.harness import RespClient, RespError


def main() -> int:
    parser = argparse.ArgumentParser(description="Interactive RESP client for redis-clone")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=6379)
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args()

    with RespClient(args.port, host=args.host, timeout=5.0) as client:
        if args.command:
            try:
                print(repr(client.cmd(*args.command)))
                return 0
            except RespError as exc:
                print(f"(error) {exc}", file=sys.stderr)
                return 1

        prompt = f"{args.host}:{args.port}> "
        while True:
            try:
                raw = input(prompt).strip()
            except (EOFError, KeyboardInterrupt):
                print()
                return 0
            if not raw:
                continue
            if raw.lower() in {"exit", "quit"}:
                return 0
            try:
                parts = shlex.split(raw)
                reply = client.cmd(*parts)
                print(repr(reply))
            except RespError as exc:
                print(f"(error) {exc}")
            except Exception as exc:
                print(f"(connection error) {exc}")
                return 1


if __name__ == "__main__":
    raise SystemExit(main())
