"""Async connection pool don gian - khong dung ORM vi cac endpoint chi doc du
lieu qua vai bang, them SQLAlchemy luc nay la abstraction thua."""

from psycopg_pool import AsyncConnectionPool


class DbPool:
    def __init__(self, dsn: str):
        self._dsn = dsn
        self.pool: AsyncConnectionPool | None = None

    async def open(self) -> None:
        self.pool = AsyncConnectionPool(self._dsn, open=False, min_size=1, max_size=10)
        await self.pool.open()

    async def close(self) -> None:
        if self.pool is not None:
            await self.pool.close()
