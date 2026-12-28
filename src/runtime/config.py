"""运行时全局配置读取模块。

综合定位与包含内容：
- 默认常量：PostgreSQL 连接串（PR1）、调度模式（默认 pg 直连，可选 kafka）、
  以及 Kafka 地址与调度主题名（PR2 增量）。
- 读取函数：每次调用实时读取环境变量，未配置时回退到本地默认值，
  方便测试或部署在不重启进程的情况下动态覆盖配置。
"""

from __future__ import annotations

import os

DEFAULT_DATABASE_URL = "postgresql://runtime:runtime@127.0.0.1:5432/runtime"
DEFAULT_DISPATCH_MODE = "pg"
VALID_DISPATCH_MODES = frozenset({"pg", "kafka"})
DEFAULT_KAFKA_BOOTSTRAP = "127.0.0.1:9092"
DEFAULT_DISPATCH_TOPIC = "task-dispatch"


def get_database_url() -> str:
    """实时读取环境变量 DATABASE_URL；未设置时回退到本地默认 PG 连接串。"""
    return os.getenv("DATABASE_URL", DEFAULT_DATABASE_URL)


def get_dispatch_mode() -> str:
    """实时读取调度传输模式 DISPATCH_MODE（默认 pg，可选 kafka）。

    - pg    : 单 PostgreSQL 直连模式，Worker 通过 FOR UPDATE SKIP LOCKED 直接消费 outbox，无需 Kafka。
    - kafka : Kafka 异步总线模式，由 Outbox Relay 投递 Kafka、Worker 手动提交位移消费。
    """
    mode = os.getenv("DISPATCH_MODE", DEFAULT_DISPATCH_MODE).strip().lower()
    if mode not in VALID_DISPATCH_MODES:
        raise ValueError(
            f"Invalid DISPATCH_MODE={mode!r}; expected one of {sorted(VALID_DISPATCH_MODES)}"
        )
    return mode


def get_kafka_bootstrap_servers() -> str:
    """实时读取环境变量 KAFKA_BOOTSTRAP_SERVERS；未设置时回退到本地默认 9092 地址。"""
    return os.getenv("KAFKA_BOOTSTRAP_SERVERS", DEFAULT_KAFKA_BOOTSTRAP)


def get_dispatch_topic() -> str:
    """实时读取环境变量 KAFKA_DISPATCH_TOPIC；未设置时回退到默认调度主题 task-dispatch。"""
    return os.getenv("KAFKA_DISPATCH_TOPIC", DEFAULT_DISPATCH_TOPIC)
