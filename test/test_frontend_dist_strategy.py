"""The served frontend build must keep the fork's strategy-wise positions view.

Flask serves frontend/dist, not frontend/src. Upstream's prebuilt dist lacks the
fork's strategy grouping, so taking it in an update drops the view silently.
"""

from pathlib import Path

ASSETS = Path(__file__).resolve().parents[1] / "frontend" / "dist" / "assets"


def test_built_positions_page_groups_by_strategy() -> None:
    chunks = list(ASSETS.glob("Positions-*.js"))
    assert chunks, "frontend/dist has no Positions chunk; run the frontend build"
    assert any("strategy_underlying" in c.read_text(encoding="utf-8") for c in chunks), (
        "frontend/dist was built without the strategy grouping; rebuild it from frontend/src"
    )
