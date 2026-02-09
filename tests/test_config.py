"""Tests for configuration loading."""

import tempfile
from pathlib import Path

from src.config.loader import build_admin_config, load_config


class TestLoadConfig:
    def test_loads_default(self):
        config = load_config()
        assert "bootstrap_servers" in config

    def test_loads_custom_file(self):
        with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
            f.write("bootstrap_servers: custom:9093\n")
            f.flush()
            config = load_config(f.name)
            assert config["bootstrap_servers"] == "custom:9093"

    def test_missing_file_returns_defaults(self):
        config = load_config("/nonexistent/path.yaml")
        assert config["bootstrap_servers"] == "localhost:9092"


class TestBuildAdminConfig:
    def test_bootstrap_override(self):
        config = {"bootstrap_servers": "default:9092", "admin_client": {}}
        result = build_admin_config(config, bootstrap_servers="override:9093")
        assert result["bootstrap.servers"] == "override:9093"

    def test_security_settings_merged(self):
        config = {
            "bootstrap_servers": "localhost:9092",
            "admin_client": {},
            "security": {"security.protocol": "SASL_SSL"},
        }
        result = build_admin_config(config)
        assert result["security.protocol"] == "SASL_SSL"

    def test_command_config_properties(self):
        with tempfile.NamedTemporaryFile(mode="w", suffix=".properties", delete=False) as f:
            f.write("sasl.mechanism=PLAIN\n")
            f.write("# comment line\n")
            f.write("sasl.username=admin\n")
            f.flush()
            config = {"bootstrap_servers": "localhost:9092", "admin_client": {}}
            result = build_admin_config(config, command_config=f.name)
            assert result["sasl.mechanism"] == "PLAIN"
            assert result["sasl.username"] == "admin"
