"""Command line entry point for the Tomato Agent harness."""

from __future__ import annotations

import argparse
import asyncio
import logging
import sys

from app import __version__
from app.harness.config import ConfigError, HarnessConfig


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="tomato-agent",
        description="Tomato Agent ACP harness",
    )
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("acp", help="serve Agent Client Protocol v1 over stdio")
    commands.add_parser("version", help="print the harness version")
    return parser


def configure_logging(level: str) -> None:
    logging.basicConfig(
        stream=sys.stderr,
        level=getattr(logging, level.upper()),
        format="%(levelname)s %(name)s: %(message)s",
        force=True,
    )


def main(argv: list[str] | None = None) -> int:
    arguments = build_parser().parse_args(argv)

    if arguments.command == "version":
        print(__version__)
        return 0

    try:
        config = HarnessConfig.from_env()
    except ConfigError as error:
        print(str(error), file=sys.stderr)
        return 2

    configure_logging(config.log_level)

    from app.acp.server import serve

    return asyncio.run(serve(config))


if __name__ == "__main__":
    raise SystemExit(main())
