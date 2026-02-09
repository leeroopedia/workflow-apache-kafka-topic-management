"""Tests for the CLI argument parser."""

import pytest

from src.cli.parser import build_parser, parse_config_overrides


class TestParseConfigOverrides:
    def test_valid_entries(self):
        result = parse_config_overrides(["retention.ms=86400000", "cleanup.policy=compact"])
        assert result == {"retention.ms": "86400000", "cleanup.policy": "compact"}

    def test_empty_list(self):
        assert parse_config_overrides([]) == {}

    def test_value_with_equals(self):
        result = parse_config_overrides(["key=val=ue"])
        assert result == {"key": "val=ue"}

    def test_invalid_format(self):
        with pytest.raises(ValueError, match="Invalid config format"):
            parse_config_overrides(["no_equals_here"])


class TestBuildParser:
    def test_create_command(self):
        parser = build_parser()
        args = parser.parse_args([
            "--bootstrap-server", "localhost:9092",
            "create",
            "--topic", "test-topic",
            "--partitions", "3",
            "--replication-factor", "2",
        ])
        assert args.command == "create"
        assert args.topic == "test-topic"
        assert args.partitions == 3
        assert args.replication_factor == 2

    def test_list_command(self):
        parser = build_parser()
        args = parser.parse_args([
            "--bootstrap-server", "localhost:9092",
            "list",
        ])
        assert args.command == "list"

    def test_describe_command(self):
        parser = build_parser()
        args = parser.parse_args([
            "--bootstrap-server", "localhost:9092",
            "describe",
            "--topic", "my-topic",
        ])
        assert args.command == "describe"
        assert args.topic == "my-topic"

    def test_alter_command(self):
        parser = build_parser()
        args = parser.parse_args([
            "--bootstrap-server", "localhost:9092",
            "alter",
            "--topic", "my-topic",
            "--config", "retention.ms=100000",
        ])
        assert args.command == "alter"
        assert args.config == ["retention.ms=100000"]

    def test_delete_command_with_if_exists(self):
        parser = build_parser()
        args = parser.parse_args([
            "--bootstrap-server", "localhost:9092",
            "delete",
            "--topic", "old-topic",
            "--if-exists",
        ])
        assert args.command == "delete"
        assert args.if_exists is True

    def test_bootstrap_server_required(self):
        parser = build_parser()
        with pytest.raises(SystemExit):
            parser.parse_args(["list"])
