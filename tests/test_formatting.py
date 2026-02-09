"""Tests for output formatting utilities."""

from src.utils.formatting import format_topic_detail, format_topic_list


class TestFormatTopicList:
    def test_sorts_names(self):
        result = format_topic_list(["z-topic", "a-topic", "m-topic"])
        assert result == "a-topic\nm-topic\nz-topic"

    def test_empty_list(self):
        assert format_topic_list([]) == ""


class TestFormatTopicDetail:
    def test_basic_output(self):
        metadata = {
            "topic": "test-topic",
            "topic_id": "abc-123",
            "partitions": 2,
            "replication_factor": 1,
            "configs": {"retention.ms": "86400000"},
            "partition_details": [
                {"partition": 0, "leader": 1, "replicas": [1], "isr": [1]},
                {"partition": 1, "leader": 1, "replicas": [1], "isr": [1]},
            ],
        }
        output = format_topic_detail(metadata)
        assert "test-topic" in output
        assert "abc-123" in output
        assert "PartitionCount: 2" in output
        assert "ReplicationFactor: 1" in output
        assert "retention.ms=86400000" in output
        assert "Partition: 0" in output
        assert "Partition: 1" in output

    def test_no_config_overrides(self):
        metadata = {
            "topic": "plain",
            "topic_id": "N/A",
            "partitions": 1,
            "replication_factor": 1,
            "configs": {},
            "partition_details": [
                {"partition": 0, "leader": 0, "replicas": [0], "isr": [0]},
            ],
        }
        output = format_topic_detail(metadata)
        assert "Configs: none" in output
