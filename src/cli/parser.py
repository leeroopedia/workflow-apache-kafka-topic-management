"""
Command-line argument parsing for the topic management tool.

Mirrors the option structure of kafka-topics.sh's TopicCommandOptions class,
adapted for Python's argparse.
"""

import argparse
from typing import Optional


def build_parser() -> argparse.ArgumentParser:
    """Build the top-level argument parser with subcommands.

    Returns:
        Configured ArgumentParser instance.
    """
    parser = argparse.ArgumentParser(
        prog="kafka-topic-manager",
        description=(
            "Manage Apache Kafka topics: create, list, describe, alter, and delete.\n"
            "A Python implementation of the kafka-topics.sh workflow."
        ),
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )

    parser.add_argument(
        "--bootstrap-server",
        required=True,
        help="REQUIRED. Kafka broker address (host:port).",
    )
    parser.add_argument(
        "--command-config",
        default=None,
        help="Property file with additional AdminClient configuration.",
    )
    parser.add_argument(
        "--config-file",
        default=None,
        help="YAML configuration file (default: config/default.yaml).",
    )
    parser.add_argument(
        "-v", "--verbose",
        action="store_true",
        help="Enable debug logging.",
    )

    subparsers = parser.add_subparsers(dest="command", help="Topic operation to perform.")

    _add_create_parser(subparsers)
    _add_list_parser(subparsers)
    _add_describe_parser(subparsers)
    _add_alter_parser(subparsers)
    _add_delete_parser(subparsers)

    return parser


def _add_create_parser(subparsers: argparse._SubParsersAction) -> None:
    p = subparsers.add_parser("create", help="Create a new topic.")
    p.add_argument("--topic", required=True, help="Topic name to create.")
    p.add_argument(
        "--partitions",
        type=int,
        default=1,
        help="Number of partitions (default: 1).",
    )
    p.add_argument(
        "--replication-factor",
        type=int,
        default=1,
        help="Replication factor (default: 1).",
    )
    p.add_argument(
        "--config",
        action="append",
        default=[],
        metavar="KEY=VALUE",
        help="Topic-level config override (repeatable). Example: --config retention.ms=86400000",
    )
    p.add_argument(
        "--if-not-exists",
        action="store_true",
        help="Suppress error if topic already exists.",
    )


def _add_list_parser(subparsers: argparse._SubParsersAction) -> None:
    p = subparsers.add_parser("list", help="List all topics.")
    p.add_argument(
        "--exclude-internal",
        action="store_true",
        default=True,
        help="Exclude internal topics (default: True).",
    )
    p.add_argument(
        "--include-internal",
        action="store_true",
        help="Include internal topics (overrides --exclude-internal).",
    )
    p.add_argument(
        "--topic",
        default=None,
        help="Regex pattern to filter topic names.",
    )


def _add_describe_parser(subparsers: argparse._SubParsersAction) -> None:
    p = subparsers.add_parser("describe", help="Describe topic details.")
    p.add_argument(
        "--topic",
        default=None,
        help="Topic name to describe. Omit to describe all topics.",
    )
    p.add_argument(
        "--if-exists",
        action="store_true",
        help="Suppress error if topic does not exist.",
    )


def _add_alter_parser(subparsers: argparse._SubParsersAction) -> None:
    p = subparsers.add_parser("alter", help="Alter topic configuration.")
    p.add_argument("--topic", required=True, help="Topic name to alter.")
    p.add_argument(
        "--config",
        action="append",
        default=[],
        metavar="KEY=VALUE",
        help="Config property to set (repeatable). Example: --config retention.ms=86400000",
    )
    p.add_argument(
        "--delete-config",
        action="append",
        default=[],
        metavar="KEY",
        help="Config property to reset to default (repeatable).",
    )


def _add_delete_parser(subparsers: argparse._SubParsersAction) -> None:
    p = subparsers.add_parser("delete", help="Delete a topic.")
    p.add_argument("--topic", required=True, help="Topic name to delete.")
    p.add_argument(
        "--if-exists",
        action="store_true",
        help="Suppress error if topic does not exist.",
    )


def parse_config_overrides(config_list: list[str]) -> dict[str, str]:
    """Parse --config KEY=VALUE arguments into a dictionary.

    Args:
        config_list: List of "key=value" strings from argparse.

    Returns:
        Dictionary of configuration properties.

    Raises:
        ValueError: If a config entry is not in KEY=VALUE format.
    """
    result: dict[str, str] = {}
    for entry in config_list:
        if "=" not in entry:
            raise ValueError(
                f"Invalid config format: '{entry}'. Expected KEY=VALUE."
            )
        key, _, value = entry.partition("=")
        result[key.strip()] = value.strip()
    return result
