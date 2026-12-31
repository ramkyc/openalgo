import gzip
import sys
from datetime import date, datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from rotate_logs import in_market_hours, rotate  # noqa: E402

TODAY = date(2026, 12, 30)


def test_rotates_open_log_and_leaves_journals(tmp_path: Path) -> None:
    logs = tmp_path / "logs"
    logs.mkdir()
    log = logs / "bot.log"
    journal = logs / "bot_decisions.jsonl"
    journal.write_text("keep\n")

    with log.open("a") as writer:
        writer.write("one\n")
        writer.flush()
        rotate(tmp_path, TODAY)
        writer.write("two\n")
        writer.flush()
        assert log.read_bytes() == b"two\n"  # no sparse gap after truncation
        rotate(tmp_path, TODAY)

    archived = logs / "archive" / "bot.2026-12-30.log.gz"
    assert gzip.decompress(archived.read_bytes()) == b"one\ntwo\n"
    assert journal.read_text() == "keep\n"


def test_expires_only_old_archives(tmp_path: Path) -> None:
    archive = tmp_path / "logs" / "archive"
    archive.mkdir(parents=True)
    old = archive / "bot.2026-12-15.log.gz"
    kept = archive / "bot.2026-12-16.log.gz"
    old.write_bytes(b"")
    kept.write_bytes(b"")

    rotate(tmp_path, TODAY)

    assert not old.exists()
    assert kept.exists()


def test_market_hours() -> None:
    assert in_market_hours(datetime(2026, 12, 30, 10, 0))
    assert not in_market_hours(datetime(2026, 12, 30, 16, 15))
    assert not in_market_hours(datetime(2027, 1, 2, 10, 0))  # Saturday
