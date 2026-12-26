"""Pure signal rules for the NIFTY BB call-selling paper bot. No I/O, so they can be tested.

Rules match the 'bot rules' replay in research/studies/nifty_bb_ob_replay (2026-12-26):
5-min bars from 09:15-15:29 prices only, close > BB(30, 3 sigma, ddof=0) upper,
bar closing before 10:30, nearest expiry at least 2 days away (Mondays allowed).
"""
from datetime import date, datetime, time, timedelta
from statistics import fmean, pstdev

BB_PERIOD = 30
BB_STD_MULT = 3.0
MIN_DTE = 2
MARKET_OPEN = time(9, 15)
MARKET_CLOSE = time(15, 30)
ENTRY_END = time(10, 30)
BAR = timedelta(minutes=5)


def in_session(ts: datetime) -> bool:
    return MARKET_OPEN <= ts.time() < MARKET_CLOSE


def bar_start(ts: datetime) -> datetime:
    return ts.replace(minute=ts.minute - ts.minute % 5, second=0, microsecond=0)


class BarBuilder:
    """5-min closes keyed by bar start. Prices outside market hours are ignored."""

    def __init__(self):
        self.closes: dict[datetime, float] = {}   # completed bars
        self.cur: datetime | None = None
        self.last = 0.0

    def load(self, rows, now: datetime) -> None:
        """rows: (timestamp, close) of 1-min history. Unfinished 5-min bars are left out."""
        for ts, close in sorted(rows):
            if in_session(ts) and bar_start(ts) + BAR <= now:
                self.closes[bar_start(ts)] = float(close)

    def tick(self, price: float, ts: datetime) -> datetime | None:
        """Returns the start time of a bar that this tick has just completed, else None."""
        if not in_session(ts):
            return None
        start, done = bar_start(ts), None
        if self.cur is not None and start > self.cur:
            self.closes[self.cur] = self.last
            done = self.cur
        if self.cur is None or start >= self.cur:
            self.cur, self.last = start, price
        return done

    def bands(self) -> dict | None:
        keys = sorted(self.closes)[-BB_PERIOD:]
        if len(keys) < BB_PERIOD:
            return None
        xs = [self.closes[k] for k in keys]
        sma, std = fmean(xs), pstdev(xs)
        return {"close": xs[-1], "sma": sma, "std": std, "upper": sma + BB_STD_MULT * std,
                "lower": sma - BB_STD_MULT * std}


def is_signal(bands: dict | None) -> bool:
    return bool(bands and bands["std"] > 0 and bands["close"] > bands["upper"])


def in_entry_window(start: datetime) -> bool:
    """A bar counts if it belongs to the session and closes before 10:30."""
    end = start + BAR
    return start.time() >= MARKET_OPEN and end.time() < ENTRY_END


def pick_expiry(dates: list[str], today: date) -> str | None:
    """dates as 'DDMMMYY'. Nearest one with at least MIN_DTE days left."""
    ok = []
    for d in dates:
        try:
            exp = datetime.strptime(d, "%d%b%y").date()
        except ValueError:
            continue
        if (exp - today).days >= MIN_DTE:
            ok.append((exp, d))
    return min(ok)[1] if ok else None
