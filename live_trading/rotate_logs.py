"""Daily rotation for the bot text logs (copy, gzip, then truncate in place).

Truncating keeps the same file open for running bots, which all write in append
mode, so nothing needs a restart. Only *.log files are touched: the .jsonl
decision records are journal data and are left alone.

Scheduled by ~/Library/LaunchAgents/com.fyers_cs.logrotate.plist (16:15 daily).
"""

import gzip
import logging
import shutil
from datetime import date, datetime, time, timedelta
from pathlib import Path

LIVE_TRADING = Path(__file__).resolve().parent
KEEP_DAYS = 14

# Plain logging: get_logger() would set up the app's own log files for this job.
logger = logging.getLogger("rotate_logs")


def in_market_hours(now: datetime) -> bool:
    return now.weekday() < 5 and time(9, 0) <= now.time() <= time(15, 40)


def rotate(root: Path, today: date, keep_days: int = KEEP_DAYS) -> list[Path]:
    """Rotate root/*.log and root/logs/*.log into root/logs/archive/."""
    archive = root / "logs" / "archive"
    archive.mkdir(parents=True, exist_ok=True)
    rotated = []

    for log in sorted([*root.glob("*.log"), *(root / "logs").glob("*.log")]):
        if log.stat().st_size == 0:
            continue
        # A second run on the same day appends another gzip member.
        target = archive / f"{log.stem}.{today.isoformat()}.log.gz"
        try:
            with log.open("r+b") as src:
                with gzip.open(target, "ab") as dst:
                    shutil.copyfileobj(src, dst)
                src.truncate(0)  # only reached if the copy succeeded
        except OSError as e:
            logger.warning("skipped %s: %s", log.name, e)
            continue
        rotated.append(log)

    cutoff = today - timedelta(days=keep_days)
    for old in archive.glob("*.log.gz"):
        stamp = old.name.removesuffix(".log.gz").rsplit(".", 1)[-1]
        try:
            expired = date.fromisoformat(stamp) < cutoff
        except ValueError:
            continue
        if expired:
            old.unlink()

    return rotated


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    now = datetime.now()
    if in_market_hours(now):
        # A missed run can fire on wake from sleep; wait for the next one.
        logger.info("market hours, not rotating")
        return
    logger.info("rotated %d log(s)", len(rotate(LIVE_TRADING, now.date())))


if __name__ == "__main__":
    main()
