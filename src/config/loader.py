"""
Configuration loader for Kafka Topic Management.

Reads YAML configuration files and merges them with command-line overrides
to produce a final configuration dictionary for the AdminClient.
"""

import logging
from pathlib import Path
from typing import Any, Optional

import yaml

logger = logging.getLogger(__name__)

DEFAULT_CONFIG_PATH = Path(__file__).resolve().parent.parent.parent / "config" / "default.yaml"


def load_config(config_path: Optional[str] = None) -> dict[str, Any]:
    """Load configuration from a YAML file.

    Args:
        config_path: Path to a YAML config file. Falls back to config/default.yaml.

    Returns:
        Parsed configuration dictionary.
    """
    path = Path(config_path) if config_path else DEFAULT_CONFIG_PATH

    if not path.exists():
        logger.warning("Config file %s not found, using built-in defaults", path)
        return _builtin_defaults()

    logger.debug("Loading configuration from %s", path)
    with open(path) as fh:
        data = yaml.safe_load(fh) or {}

    return data


def build_admin_config(
    config: dict[str, Any],
    bootstrap_servers: Optional[str] = None,
    command_config: Optional[str] = None,
) -> dict[str, str]:
    """Build a flat config dict suitable for confluent_kafka.AdminClient.

    Args:
        config: Parsed YAML configuration.
        bootstrap_servers: Override for bootstrap.servers.
        command_config: Path to a Java-style properties file with extra client config.

    Returns:
        Dictionary of AdminClient configuration properties.
    """
    admin_conf: dict[str, str] = {}

    # Base bootstrap servers
    servers = bootstrap_servers or config.get("bootstrap_servers", "localhost:9092")
    admin_conf["bootstrap.servers"] = servers

    # Merge admin_client section
    for key, value in config.get("admin_client", {}).items():
        admin_conf[str(key)] = str(value)

    # Merge security section
    for key, value in config.get("security", {}).items():
        admin_conf[str(key)] = str(value)

    # Merge command-config properties file (Java .properties format)
    if command_config:
        props = _load_properties(command_config)
        admin_conf.update(props)

    return admin_conf


def _load_properties(path: str) -> dict[str, str]:
    """Read a Java-style .properties file into a dict."""
    props: dict[str, str] = {}
    with open(path) as fh:
        for line in fh:
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            if "=" in line:
                key, _, value = line.partition("=")
                props[key.strip()] = value.strip()
    return props


def _builtin_defaults() -> dict[str, Any]:
    return {
        "bootstrap_servers": "localhost:9092",
        "topic_defaults": {"partitions": 1, "replication_factor": 1},
        "admin_client": {},
    }
