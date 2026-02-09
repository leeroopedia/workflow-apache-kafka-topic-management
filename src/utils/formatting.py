"""
Output formatting helpers for topic management commands.

Mirrors the output style of the Kafka CLI tools (kafka-topics.sh)
so that users see familiar formatting.
"""

from typing import Any


def format_topic_list(topics: list[str]) -> str:
    """Format a list of topic names, one per line."""
    return "\n".join(sorted(topics))


def format_topic_detail(metadata: dict[str, Any]) -> str:
    """Format detailed topic description matching kafka-topics.sh --describe output.

    Args:
        metadata: Dictionary with keys 'topic', 'topic_id', 'partitions',
                  'replication_factor', 'configs', and 'partition_details'.

    Returns:
        Multi-line string describing the topic.
    """
    lines: list[str] = []

    # Header line
    config_entries = metadata.get("configs", {})
    config_str = ",".join(f"{k}={v}" for k, v in sorted(config_entries.items()))
    header = (
        f"Topic: {metadata['topic']}\t"
        f"TopicId: {metadata.get('topic_id', 'N/A')}\t"
        f"PartitionCount: {metadata['partitions']}\t"
        f"ReplicationFactor: {metadata['replication_factor']}\t"
        f"Configs: {config_str if config_str else 'none'}"
    )
    lines.append(header)

    # Partition lines
    for part in metadata.get("partition_details", []):
        line = (
            f"\tTopic: {metadata['topic']}\t"
            f"Partition: {part['partition']}\t"
            f"Leader: {part['leader']}\t"
            f"Replicas: {_id_list(part['replicas'])}\t"
            f"Isr: {_id_list(part['isr'])}"
        )
        lines.append(line)

    return "\n".join(lines)


def _id_list(ids: list[int]) -> str:
    return ",".join(str(i) for i in ids)
