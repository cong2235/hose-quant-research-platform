"""CLI entrypoint: python main.py backfill | replay"""

import argparse
import asyncio
import logging
import os

from dotenv import load_dotenv

from publisher import Publisher
from sources.dnse_source import DNSESource
from sources.replay_source import ReplaySource
from sources.macro_source import backfill_macro_history
from sources.vnstock_source import (
    backfill_history,
    backfill_index,
    backfill_intraday_history,
    load_sectors_config,
    poll_foreign_flow,
)

log = logging.getLogger(__name__)

SECTORS_PATH = os.path.join(os.path.dirname(__file__), "config", "sectors.yaml")


def _all_symbols() -> list[str]:
    cfg = load_sectors_config(SECTORS_PATH)
    return [t for sector in cfg["sectors"].values() for t in sector["tickers"]]


async def cmd_dnse(redis_url: str) -> None:
    source = DNSESource(
        api_key=os.environ["DNSE_API_KEY"],
        api_secret=os.environ["DNSE_API_SECRET"],
        symbols=_all_symbols(),
    )
    await Publisher(source, redis_url).run()


async def cmd_replay(redis_url: str, dsn: str, speed: float) -> None:
    window_days = int(os.environ.get("REPLAY_WINDOW_DAYS", "60"))
    interval = os.environ.get("REPLAY_INTERVAL", "1d")
    max_sim_gap_sec = os.environ.get("REPLAY_MAX_SIM_GAP_SEC")
    source = ReplaySource(
        dsn=dsn,
        symbols=_all_symbols(),
        speed=speed,
        interval=interval,
        window_days=window_days,
        loop=True,
        max_sim_gap_sec=float(max_sim_gap_sec) if max_sim_gap_sec else None,
    )
    await Publisher(source, redis_url).run()


def main() -> None:
    load_dotenv()
    logging.basicConfig(level=logging.INFO)

    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="command", required=True)

    p_backfill = sub.add_parser("backfill")
    p_backfill.add_argument("--start", default="2023-01-01")
    p_backfill.add_argument("--end", default=None)

    p_backfill_intraday = sub.add_parser("backfill-intraday")
    p_backfill_intraday.add_argument("--days", type=int, default=90)

    p_backfill_macro = sub.add_parser("backfill-macro")
    p_backfill_macro.add_argument("--start", default="2022-01-01")
    p_backfill_macro.add_argument("--end", default=None)

    sub.add_parser("replay")
    sub.add_parser("dnse")
    sub.add_parser("poll-foreign")

    args = parser.parse_args()
    dsn = os.environ["DATABASE_URL"]
    redis_url = os.environ["REDIS_URL"]

    if args.command == "backfill":
        from datetime import date

        end = args.end or date.today().isoformat()
        backfill_history(dsn, SECTORS_PATH, args.start, end)
        backfill_index(dsn, "VNINDEX", args.start, end)
    elif args.command == "backfill-intraday":
        backfill_intraday_history(dsn, SECTORS_PATH, days=args.days)
    elif args.command == "backfill-macro":
        from datetime import date

        end = args.end or date.today().isoformat()
        backfill_macro_history(dsn, args.start, end)
    elif args.command == "replay":
        speed = float(os.environ.get("REPLAY_SPEED", "60"))
        asyncio.run(cmd_replay(redis_url, dsn, speed))
    elif args.command == "dnse":
        asyncio.run(cmd_dnse(redis_url))
    elif args.command == "poll-foreign":
        n = poll_foreign_flow(dsn, _all_symbols())
        log.info("da poll khoi ngoai cho %d ma", n)


if __name__ == "__main__":
    main()
