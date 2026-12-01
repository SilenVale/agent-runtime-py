from __future__ import annotations

import os

DEFAULT_DATABASE_URL = "postgresql://runtime:runtime@127.0.0.1:5432/runtime"
DEFAULT_KAFKA_BOOTSTRAP = "127.0.0.1:9092"
DEFAULT_DISPATCH_TOPIC = "task-dispatch"


def get_database_url() -> str:
    return os.getenv("DATABASE_URL", DEFAULT_DATABASE_URL)


def get_kafka_bootstrap_servers() -> str:
    return os.getenv("KAFKA_BOOTSTRAP_SERVERS", DEFAULT_KAFKA_BOOTSTRAP)


def get_dispatch_topic() -> str:
    return os.getenv("KAFKA_DISPATCH_TOPIC", DEFAULT_DISPATCH_TOPIC)
