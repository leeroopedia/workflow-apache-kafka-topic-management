#!/usr/bin/env python3
"""
Kafka Topic Management CLI.

Manage Apache Kafka topics (create, list, describe, alter, delete) through
the AdminClient API — a Python equivalent of kafka-topics.sh.

Usage:
    python scripts/manage_topics.py --bootstrap-server localhost:9092 create --topic my-topic --partitions 3 --replication-factor 1
    python scripts/manage_topics.py --bootstrap-server localhost:9092 list
    python scripts/manage_topics.py --bootstrap-server localhost:9092 describe --topic my-topic
    python scripts/manage_topics.py --bootstrap-server localhost:9092 alter --topic my-topic --config retention.ms=86400000
    python scripts/manage_topics.py --bootstrap-server localhost:9092 delete --topic my-topic
    python scripts/manage_topics.py --help
"""

import logging
import sys
from pathlib import Path

# Ensure the project root is on sys.path so that 'src' is importable
_project_root = Path(__file__).resolve().parent.parent
if str(_project_root) not in sys.path:
    sys.path.insert(0, str(_project_root))

from src.admin.client import KafkaTopicAdmin
from src.cli.commands import dispatch
from src.cli.parser import build_parser
from src.config.loader import build_admin_config, load_config

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger(__name__)


def main() -> int:
    parser = build_parser()
    args = parser.parse_args()

    if args.verbose:
        logging.getLogger().setLevel(logging.DEBUG)

    if not args.command:
        parser.print_help()
        return 1

    # Load configuration
    config = load_config(args.config_file)
    admin_config = build_admin_config(
        config,
        bootstrap_servers=args.bootstrap_server,
        command_config=args.command_config,
    )

    logger.info("Starting topic management — command: %s", args.command)

    admin = KafkaTopicAdmin(admin_config)
    try:
        exit_code = dispatch(args, admin)
    finally:
        admin.close()

    logger.info("Completed.")
    return exit_code


if __name__ == "__main__":
    sys.exit(main())
