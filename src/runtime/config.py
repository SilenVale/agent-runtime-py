from __future__ import annotations

import os

DEFAULT_DATABASE_URL = "postgresql://runtime:runtime@127.0.0.1:5432/runtime"


def get_database_url() -> str:
    return os.getenv("DATABASE_URL", DEFAULT_DATABASE_URL)
