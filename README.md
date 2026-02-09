# Apache Kafka Topic Management

> Python CLI tool for managing Kafka topics — create, list, describe, alter, and delete — using the AdminClient API.

## Overview

### What is this?

A command-line tool that lets you manage topics in an Apache Kafka cluster. It wraps the Kafka AdminClient protocol to provide the same operations available through `kafka-topics.sh` and `kafka-configs.sh`, implemented in Python with the `confluent-kafka` library.

### Why use this?

Kafka's built-in shell scripts require a full Kafka installation and a JVM. This tool provides the same core topic management operations as a lightweight Python package, making it easy to integrate into automation scripts, CI/CD pipelines, or environments where a JVM is not available.

### When to use this?

Use this workflow when you need to:
- Create, inspect, modify, or remove topics in a running Kafka cluster
- Script topic provisioning as part of infrastructure automation
- Inspect topic partition layout and configuration without the Kafka CLI

**Example use cases:**
- Provisioning topics with specific partition counts and replication factors for a new service
- Auditing topic configurations across a cluster
- Automating topic lifecycle management in deployment pipelines

---

## Quick Start

### Prerequisites

- Python 3.10+
- A running Apache Kafka cluster (or access to one)
- Network access to the Kafka bootstrap server

### Installation

```bash
git clone https://github.com/leeroopedia/workflow-apache-kafka-topic-management.git
cd workflow-apache-kafka-topic-management
pip install -r requirements.txt
```

### Basic Usage

```bash
# Create a topic with 3 partitions
python scripts/manage_topics.py --bootstrap-server localhost:9092 \
    create --topic my-events --partitions 3 --replication-factor 1

# List all topics
python scripts/manage_topics.py --bootstrap-server localhost:9092 list

# Describe a specific topic
python scripts/manage_topics.py --bootstrap-server localhost:9092 \
    describe --topic my-events

# Alter topic configuration
python scripts/manage_topics.py --bootstrap-server localhost:9092 \
    alter --topic my-events --config retention.ms=86400000

# Delete a topic
python scripts/manage_topics.py --bootstrap-server localhost:9092 \
    delete --topic my-events
```

---

## Project Structure

```
workflow-apache-kafka-topic-management/
├── README.md
├── requirements.txt
├── config/
│   └── default.yaml            # Default settings (bootstrap server, topic defaults)
├── src/
│   ├── __init__.py
│   ├── admin/
│   │   ├── __init__.py
│   │   └── client.py           # KafkaTopicAdmin — core CRUD operations
│   ├── cli/
│   │   ├── __init__.py
│   │   ├── parser.py           # Argument parsing (mirrors TopicCommandOptions)
│   │   └── commands.py         # Subcommand dispatch and handlers
│   ├── config/
│   │   ├── __init__.py
│   │   └── loader.py           # YAML and properties file loading
│   └── utils/
│       ├── __init__.py
│       └── formatting.py       # Output formatting (matches kafka-topics.sh style)
├── scripts/
│   └── manage_topics.py        # Main entry point
├── tests/
│   ├── __init__.py
│   ├── test_parser.py          # CLI parser tests
│   ├── test_formatting.py      # Formatting tests
│   └── test_config.py          # Config loader tests
└── .gitignore
```

**Why this structure?** Topic management is an operations/CLI tool workflow. The structure separates concerns into:
- `src/admin/` — the AdminClient wrapper (business logic independent of CLI)
- `src/cli/` — argument parsing and command dispatch
- `src/config/` — configuration loading from YAML and properties files
- `src/utils/` — output formatting that matches the familiar `kafka-topics.sh` style
- `scripts/` — entry point that wires everything together

This makes it straightforward to import `KafkaTopicAdmin` directly in Python code without going through the CLI.

---

## Configuration

### YAML Configuration File

The default configuration lives in `config/default.yaml`. Override it with `--config-file`:

```bash
python scripts/manage_topics.py --config-file config/production.yaml \
    --bootstrap-server prod-broker:9092 list
```

### Command Config (Properties File)

For security settings (SASL, SSL), pass a Java-style properties file with `--command-config`:

```bash
python scripts/manage_topics.py --bootstrap-server prod-broker:9092 \
    --command-config client.properties list
```

Example `client.properties`:
```properties
security.protocol=SASL_SSL
sasl.mechanism=PLAIN
sasl.username=admin
sasl.password=secret
ssl.ca.location=/path/to/ca-cert.pem
```

### Key Parameters

| Parameter | Description | Default |
|-----------|-------------|---------|
| `--bootstrap-server` | Kafka broker address (required) | — |
| `--command-config` | Properties file for AdminClient security config | None |
| `--config-file` | YAML configuration file | `config/default.yaml` |
| `-v, --verbose` | Enable debug logging | False |

### Create Command Options

| Parameter | Description | Default |
|-----------|-------------|---------|
| `--topic` | Topic name (required) | — |
| `--partitions` | Number of partitions | 1 |
| `--replication-factor` | Replication factor | 1 |
| `--config KEY=VALUE` | Topic-level config override (repeatable) | — |
| `--if-not-exists` | Suppress error if topic exists | False |

### Alter Command Options

| Parameter | Description | Default |
|-----------|-------------|---------|
| `--topic` | Topic name (required) | — |
| `--config KEY=VALUE` | Config to set (repeatable) | — |
| `--delete-config KEY` | Config to reset to default (repeatable) | — |

---

## Detailed Usage

### Step-by-Step Guide

The workflow follows six steps that mirror the Kafka CLI:

1. **Bootstrap Connection** — The tool connects to the cluster using the `--bootstrap-server` address. The AdminClient discovers the full cluster topology via metadata requests.

2. **Create Topic** — Sends a `CreateTopics` request to the cluster controller with the specified partitions, replication factor, and optional config overrides.

3. **List Topics** — Fetches cluster metadata and filters topic names. Internal topics (prefixed with `__`) are hidden by default.

4. **Describe Topic** — Combines topic metadata (partitions, leaders, replicas, ISR) with configuration overrides into a detailed view.

5. **Alter Topic Configuration** — Sends configuration changes that take effect immediately without broker restart.

6. **Delete Topic** — Marks the topic for deletion. Data removal happens asynchronously in the background.

### Using as a Library

```python
from src.admin.client import KafkaTopicAdmin

admin = KafkaTopicAdmin({"bootstrap.servers": "localhost:9092"})

# Create
admin.create_topic("events", num_partitions=6, replication_factor=3)

# List
for topic in admin.list_topics():
    print(topic)

# Describe
detail = admin.describe_topic("events")
print(detail["partitions"], "partitions")

# Alter config
admin.alter_topic_config("events", {"retention.ms": "604800000"})

# Delete
admin.delete_topic("events")

admin.close()
```

---

## Development

### Running Tests

```bash
pip install pytest
pytest tests/ -v
```

The tests cover argument parsing, output formatting, and configuration loading. They do not require a running Kafka cluster.

---

## References

- [Apache Kafka source repository](https://github.com/apache/kafka)
- [Kafka Operations documentation](https://kafka.apache.org/documentation/#operations)
- [TopicCommand.java](https://github.com/apache/kafka/blob/trunk/tools/src/main/java/org/apache/kafka/tools/TopicCommand.java) — reference Java implementation
- [confluent-kafka-python](https://github.com/confluentinc/confluent-kafka-python) — Python client library

---

## License

Apache License 2.0
