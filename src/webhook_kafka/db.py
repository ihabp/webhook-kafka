import os
from collections.abc import Iterator
from contextlib import contextmanager

import psycopg
from psycopg_pool import ConnectionPool

DEFAULT_DATABASE_URL = "postgresql://webhook:webhook@localhost:5432/webhook_kafka"


def database_url() -> str:
    return os.getenv("DATABASE_URL", DEFAULT_DATABASE_URL)


class Database:
    """A small pool of PostgreSQL connections shared by the stores."""

    def __init__(self, conninfo: str, max_size: int = 10, timeout: float = 10):
        self.pool = ConnectionPool(
            conninfo, min_size=1, max_size=max_size, timeout=timeout, open=False
        )
        self.pool.open(wait=True, timeout=timeout)

    @contextmanager
    def connection(self) -> Iterator[psycopg.Connection]:
        # Commits when the block succeeds, rolls back when it raises.
        with self.pool.connection() as connection:
            yield connection

    def close(self) -> None:
        self.pool.close()
