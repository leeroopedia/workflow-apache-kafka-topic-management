"""
Kafka AdminClient wrapper for topic management operations.

Provides a high-level Python interface around confluent_kafka.admin.AdminClient
that mirrors the operations available in the Kafka CLI:
  - Create topics   (kafka-topics.sh --create)
  - List topics      (kafka-topics.sh --list)
  - Describe topics  (kafka-topics.sh --describe)
  - Alter configs    (kafka-configs.sh --alter)
  - Delete topics    (kafka-topics.sh --delete)

Reference implementation:
  tools/src/main/java/org/apache/kafka/tools/TopicCommand.java
  clients/src/main/java/org/apache/kafka/clients/admin/KafkaAdminClient.java
"""

import logging
from typing import Any, Optional

from confluent_kafka import KafkaException
from confluent_kafka.admin import (
    AdminClient,
    ConfigResource,
    NewPartitions,
    NewTopic,
    ResourceType,
)

logger = logging.getLogger(__name__)

# Internal topic prefixes that kafka-topics.sh hides by default
_INTERNAL_PREFIXES = ("__",)


class TopicExistsError(Exception):
    """Raised when attempting to create a topic that already exists."""


class TopicNotFoundError(Exception):
    """Raised when a referenced topic does not exist."""


class KafkaTopicAdmin:
    """High-level wrapper around confluent_kafka AdminClient for topic CRUD.

    Args:
        admin_config: Dictionary of AdminClient configuration properties.
            Must include at least ``bootstrap.servers``.

    Example::

        admin = KafkaTopicAdmin({"bootstrap.servers": "localhost:9092"})
        admin.create_topic("my-topic", num_partitions=3, replication_factor=1)
        topics = admin.list_topics()
        detail = admin.describe_topic("my-topic")
        admin.alter_topic_config("my-topic", {"retention.ms": "86400000"})
        admin.delete_topic("my-topic")
        admin.close()
    """

    def __init__(self, admin_config: dict[str, str]) -> None:
        logger.info(
            "Connecting to Kafka cluster at %s",
            admin_config.get("bootstrap.servers", "<not set>"),
        )
        self._admin = AdminClient(admin_config)

    # ------------------------------------------------------------------
    # Step 2: Create Topic
    # ------------------------------------------------------------------
    def create_topic(
        self,
        topic_name: str,
        num_partitions: int = 1,
        replication_factor: int = 1,
        config: Optional[dict[str, str]] = None,
        if_not_exists: bool = False,
    ) -> None:
        """Create a new Kafka topic.

        Mirrors ``TopicCommand.TopicService.createTopic`` and
        ``KafkaAdminClient.createTopics``.

        Args:
            topic_name: Name of the topic to create.
            num_partitions: Number of partitions.
            replication_factor: Replication factor for each partition.
            config: Optional topic-level configuration overrides
                (e.g. ``{"retention.ms": "604800000"}``).
            if_not_exists: When True, suppress the error if the topic already exists.

        Raises:
            TopicExistsError: If the topic exists and *if_not_exists* is False.
            KafkaException: On other broker-side errors.
        """
        if replication_factor < 1 or replication_factor > 32767:
            raise ValueError(
                f"replication_factor must be between 1 and 32767, got {replication_factor}"
            )
        if num_partitions < 1:
            raise ValueError(
                f"num_partitions must be >= 1, got {num_partitions}"
            )

        # Warn about metric-name collisions (matches TopicCommand behaviour)
        if "." in topic_name and "_" in topic_name:
            logger.warning(
                "Topic name '%s' contains both '.' and '_'. "
                "Due to metric-name limitations, this may cause collisions. "
                "Prefer using one or the other.",
                topic_name,
            )

        new_topic = NewTopic(
            topic_name,
            num_partitions=num_partitions,
            replication_factor=replication_factor,
            config=config or {},
        )

        logger.info(
            "Creating topic '%s' (partitions=%d, replication_factor=%d)",
            topic_name,
            num_partitions,
            replication_factor,
        )

        futures = self._admin.create_topics([new_topic], request_timeout=30.0)
        for name, future in futures.items():
            try:
                future.result()  # Block until complete
                logger.info("Created topic '%s'.", name)
            except KafkaException as exc:
                if if_not_exists and "TOPIC_ALREADY_EXISTS" in str(exc):
                    logger.info("Topic '%s' already exists (--if-not-exists).", name)
                    return
                raise TopicExistsError(
                    f"Topic '{name}' already exists"
                ) from exc if "TOPIC_ALREADY_EXISTS" in str(exc) else exc

    # ------------------------------------------------------------------
    # Step 3: List Topics
    # ------------------------------------------------------------------
    def list_topics(
        self,
        exclude_internal: bool = True,
        topic_filter: Optional[str] = None,
    ) -> list[str]:
        """List topic names in the cluster.

        Mirrors ``TopicCommand.TopicService.listTopics`` and
        ``KafkaAdminClient.listTopics``.

        Args:
            exclude_internal: Hide internal topics (those prefixed with ``__``).
            topic_filter: Optional regex pattern to include only matching topics.

        Returns:
            Sorted list of topic name strings.
        """
        logger.debug("Fetching cluster metadata for topic listing")
        metadata = self._admin.list_topics(timeout=30)
        all_topics = sorted(metadata.topics.keys())

        if exclude_internal:
            all_topics = [
                t for t in all_topics
                if not any(t.startswith(p) for p in _INTERNAL_PREFIXES)
            ]

        if topic_filter:
            import re

            pattern = re.compile(topic_filter)
            all_topics = [t for t in all_topics if pattern.search(t)]

        logger.info("Found %d topic(s)", len(all_topics))
        return all_topics

    # ------------------------------------------------------------------
    # Step 4: Describe Topic
    # ------------------------------------------------------------------
    def describe_topic(self, topic_name: str) -> dict[str, Any]:
        """Describe a single topic in detail.

        Mirrors ``TopicCommand.TopicService.describeTopic`` and
        ``KafkaAdminClient.describeTopics`` combined with ``describeConfigs``.

        Args:
            topic_name: Name of the topic to describe.

        Returns:
            Dictionary containing topic metadata::

                {
                    "topic": str,
                    "topic_id": str,
                    "partitions": int,
                    "replication_factor": int,
                    "configs": {str: str},
                    "partition_details": [
                        {
                            "partition": int,
                            "leader": int,
                            "replicas": [int],
                            "isr": [int],
                        },
                        ...
                    ],
                }

        Raises:
            TopicNotFoundError: If the topic does not exist.
        """
        logger.debug("Describing topic '%s'", topic_name)
        metadata = self._admin.list_topics(timeout=30)

        if topic_name not in metadata.topics:
            raise TopicNotFoundError(f"Topic '{topic_name}' does not exist")

        topic_meta = metadata.topics[topic_name]
        if topic_meta.error is not None:
            raise KafkaException(topic_meta.error)

        partition_details = []
        for pid, part in sorted(topic_meta.partitions.items()):
            partition_details.append({
                "partition": pid,
                "leader": part.leader,
                "replicas": list(part.replicas),
                "isr": list(part.isrs),
            })

        # Determine replication factor from partition 0
        replication_factor = (
            len(partition_details[0]["replicas"]) if partition_details else 0
        )

        # Fetch topic-level config overrides
        configs = self._describe_configs(topic_name)

        return {
            "topic": topic_name,
            "topic_id": getattr(topic_meta, "topic_id", "N/A"),
            "partitions": len(partition_details),
            "replication_factor": replication_factor,
            "configs": configs,
            "partition_details": partition_details,
        }

    def describe_topics(
        self,
        topic_names: list[str],
        exclude_internal: bool = True,
    ) -> list[dict[str, Any]]:
        """Describe multiple topics. If *topic_names* is empty, describe all.

        Args:
            topic_names: Topic names to describe. Empty list means all topics.
            exclude_internal: Whether to skip internal topics when listing all.

        Returns:
            List of topic detail dictionaries (same shape as describe_topic).
        """
        if not topic_names:
            topic_names = self.list_topics(exclude_internal=exclude_internal)

        results = []
        for name in sorted(topic_names):
            try:
                results.append(self.describe_topic(name))
            except TopicNotFoundError:
                logger.warning("Topic '%s' not found, skipping", name)
        return results

    # ------------------------------------------------------------------
    # Step 5: Alter Topic Configuration
    # ------------------------------------------------------------------
    def alter_topic_config(
        self,
        topic_name: str,
        config_updates: dict[str, str],
    ) -> None:
        """Alter topic-level configuration properties.

        Mirrors ``KafkaAdminClient.incrementalAlterConfigs``.
        Uses incremental config updates so only specified keys are changed.

        Args:
            topic_name: Topic whose configuration to alter.
            config_updates: Mapping of config keys to new values.
                Pass a value of ``""`` (empty string) to delete/reset a config key.

        Raises:
            TopicNotFoundError: If the topic does not exist.
            KafkaException: On broker-side errors.
        """
        # Verify topic exists
        metadata = self._admin.list_topics(timeout=30)
        if topic_name not in metadata.topics:
            raise TopicNotFoundError(f"Topic '{topic_name}' does not exist")

        resource = ConfigResource(ResourceType.TOPIC, topic_name)

        for key, value in config_updates.items():
            resource.set_config(key, value)

        logger.info(
            "Altering config for topic '%s': %s",
            topic_name,
            config_updates,
        )

        futures = self._admin.alter_configs([resource], request_timeout=30.0)
        for res, future in futures.items():
            try:
                future.result()
                logger.info("Configuration updated for %s.", res)
            except KafkaException:
                logger.error("Failed to alter config for %s", res)
                raise

    # ------------------------------------------------------------------
    # Step 6: Delete Topic
    # ------------------------------------------------------------------
    def delete_topic(
        self,
        topic_name: str,
        if_exists: bool = False,
    ) -> None:
        """Delete a topic.

        Mirrors ``TopicCommand.TopicService.deleteTopic`` and
        ``KafkaAdminClient.deleteTopics``.

        Args:
            topic_name: Name of the topic to delete.
            if_exists: When True, suppress the error if the topic doesn't exist.

        Raises:
            TopicNotFoundError: If the topic doesn't exist and *if_exists* is False.
            KafkaException: On broker-side errors.
        """
        # Check existence first
        metadata = self._admin.list_topics(timeout=30)
        if topic_name not in metadata.topics:
            if if_exists:
                logger.info("Topic '%s' does not exist (--if-exists).", topic_name)
                return
            raise TopicNotFoundError(f"Topic '{topic_name}' does not exist")

        logger.info("Deleting topic '%s'", topic_name)
        futures = self._admin.delete_topics([topic_name], request_timeout=30.0)
        for name, future in futures.items():
            try:
                future.result()
                logger.info("Deleted topic '%s'.", name)
            except KafkaException:
                logger.error("Failed to delete topic '%s'", name)
                raise

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------
    def _describe_configs(self, topic_name: str) -> dict[str, str]:
        """Fetch topic-level configuration overrides."""
        resource = ConfigResource(ResourceType.TOPIC, topic_name)
        futures = self._admin.describe_configs([resource], request_timeout=30.0)
        configs: dict[str, str] = {}
        for res, future in futures.items():
            try:
                result = future.result()
                for entry in result.values():
                    # Only include non-default (overridden) values
                    if not entry.is_default:
                        configs[entry.name] = entry.value
            except KafkaException:
                logger.warning("Could not fetch configs for %s", res)
        return configs

    def close(self) -> None:
        """Release AdminClient resources."""
        logger.debug("Closing AdminClient connection")
        # confluent_kafka AdminClient does not require explicit close,
        # but we keep the method for interface consistency.
