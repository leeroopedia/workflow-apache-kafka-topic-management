"""
Command dispatch for the topic management CLI.

Each public function corresponds to a subcommand and orchestrates
the interaction between argument parsing, the admin client, and output.
"""

import argparse
import logging
import sys
from typing import Any

from src.admin.client import KafkaTopicAdmin, TopicExistsError, TopicNotFoundError
from src.cli.parser import parse_config_overrides
from src.utils.formatting import format_topic_detail, format_topic_list

logger = logging.getLogger(__name__)


def dispatch(args: argparse.Namespace, admin: KafkaTopicAdmin) -> int:
    """Route to the appropriate command handler.

    Args:
        args: Parsed CLI arguments.
        admin: Initialised KafkaTopicAdmin instance.

    Returns:
        Exit code (0 on success, 1 on error).
    """
    handlers = {
        "create": cmd_create,
        "list": cmd_list,
        "describe": cmd_describe,
        "alter": cmd_alter,
        "delete": cmd_delete,
    }

    handler = handlers.get(args.command)
    if handler is None:
        print("Error: no command specified. Use --help for usage.", file=sys.stderr)
        return 1

    try:
        handler(args, admin)
        return 0
    except (TopicExistsError, TopicNotFoundError, ValueError) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1
    except Exception as exc:
        logger.exception("Unexpected error")
        print(f"Error: {exc}", file=sys.stderr)
        return 1


def cmd_create(args: argparse.Namespace, admin: KafkaTopicAdmin) -> None:
    """Handle the 'create' subcommand."""
    config_overrides = parse_config_overrides(args.config)

    admin.create_topic(
        topic_name=args.topic,
        num_partitions=args.partitions,
        replication_factor=args.replication_factor,
        config=config_overrides if config_overrides else None,
        if_not_exists=args.if_not_exists,
    )
    print(f"Created topic {args.topic}.")


def cmd_list(args: argparse.Namespace, admin: KafkaTopicAdmin) -> None:
    """Handle the 'list' subcommand."""
    exclude_internal = not getattr(args, "include_internal", False)
    topic_filter = getattr(args, "topic", None)

    topics = admin.list_topics(
        exclude_internal=exclude_internal,
        topic_filter=topic_filter,
    )
    print(format_topic_list(topics))


def cmd_describe(args: argparse.Namespace, admin: KafkaTopicAdmin) -> None:
    """Handle the 'describe' subcommand."""
    topic_name = getattr(args, "topic", None)
    if_exists = getattr(args, "if_exists", False)

    if topic_name:
        try:
            detail = admin.describe_topic(topic_name)
            print(format_topic_detail(detail))
        except TopicNotFoundError:
            if if_exists:
                return
            raise
    else:
        details = admin.describe_topics(topic_names=[])
        for detail in details:
            print(format_topic_detail(detail))
            print()


def cmd_alter(args: argparse.Namespace, admin: KafkaTopicAdmin) -> None:
    """Handle the 'alter' subcommand."""
    config_updates = parse_config_overrides(args.config)

    # Handle --delete-config by setting values to empty string (reset to default)
    for key in args.delete_config:
        config_updates[key.strip()] = ""

    if not config_updates:
        print("Error: no configuration changes specified. Use --config or --delete-config.", file=sys.stderr)
        raise ValueError("No configuration changes specified")

    admin.alter_topic_config(
        topic_name=args.topic,
        config_updates=config_updates,
    )
    print(f"Updated configuration for topic {args.topic}.")


def cmd_delete(args: argparse.Namespace, admin: KafkaTopicAdmin) -> None:
    """Handle the 'delete' subcommand."""
    admin.delete_topic(
        topic_name=args.topic,
        if_exists=args.if_exists,
    )
    print(f"Deleted topic {args.topic}.")
