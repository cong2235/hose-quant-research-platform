"""Entrypoint rieng thay vi `uvicorn app.main:app` truc tiep: uvicorn tren
Windows tu chon thang ProactorEventLoop trong loop_factory cua no (bo qua
asyncio event loop policy), nen psycopg async se loi. Cach duy nhat khac phuc
la tu tao SelectorEventLoop va goi Server.serve() thu cong, khong qua
Server.run()/uvicorn.run() (noi chon loop_factory kia)."""

import asyncio
import os
import sys

import uvicorn


async def _main() -> None:
    config = uvicorn.Config(
        "app.main:app",
        host="127.0.0.1",
        port=int(os.environ.get("BACKEND_PORT", 8000)),
    )
    server = uvicorn.Server(config)
    await server.serve()


if __name__ == "__main__":
    if sys.platform == "win32":
        loop = asyncio.SelectorEventLoop()
        asyncio.set_event_loop(loop)
        loop.run_until_complete(_main())
    else:
        asyncio.run(_main())
