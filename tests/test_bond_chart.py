from pathlib import Path
from unittest.mock import Mock

import pandas as pd
import pytest
from streamlit.testing.v1 import AppTest

from superchart import bond_chart


@pytest.fixture
def history():
    return pd.DataFrame({
        "open_YTM": [16, 14, 15, 16, 17],
        "high_YTM": [15, 13, 14, 15, 16],
        "low_YTM": [18, 16, 17, 18, 19],
        "last_YTM": [17, 15, 16, 17, 18],
        "value": [30, 10, 20, 30, 40],
    }, index=["2026-12-04", "2026-11-30", "2026-12-03", "2026-12-04", "2026-12-07"])


def test_daily_candles_are_unique_sorted_and_use_yield_extremes(history):
    candles = bond_chart.prepare_candles(history, "YTM", "Daily")
    assert list(candles.index.strftime("%Y-%m-%d")) == [
        "2026-11-30", "2026-12-03", "2026-12-04", "2026-12-07",
    ]
    assert candles.loc["2026-12-04"].to_dict() == {
        "open": 16, "high": 18, "low": 15, "close": 17, "value": 30,
    }


def test_last_valid_snapshot_wins_before_aggregation(history):
    history.loc[history.index == "2026-12-04", "value"] = [5, 30]
    weekly = bond_chart.prepare_candles(history, "YTM", "Weekly")
    assert weekly.loc["2026-12-04"].to_dict() == {
        "open": 14, "high": 18, "low": 13, "close": 17, "value": 60,
    }
    assert weekly.index[-1] == pd.Timestamp("2026-12-07")


def test_monthly_turnover_counts_each_day_once(history):
    monthly = bond_chart.prepare_candles(history, "YTM", "Monthly")
    assert monthly["value"].tolist() == [10, 90]
    assert monthly.index[-1] == pd.Timestamp("2026-12-07")


@pytest.mark.parametrize("page, ticker_file", [
    ("moex_bonds", "ticker_list_bonds.p"),
    ("moex_bonds_zo", "ticker_list_zo_bonds.p"),
])
def test_bond_pages_send_aligned_series(page, ticker_file, history, tmp_path, monkeypatch):
    monkeypatch.setenv("PATH_TO_DATA_FOLDER", str(tmp_path))
    pd.Series(["Bond"]).to_pickle(tmp_path / ticker_file)
    if page == "moex_bonds_zo":
        history = history.assign(px_RUB_open=100, px_RUB_high=103, px_RUB_low=98, px_RUB_last=99)
    pd.to_pickle({"Bond": history}, tmp_path / "base_dict_bonds.p")
    render = Mock()
    monkeypatch.setattr(bond_chart, "renderLightweightCharts", render)
    path = Path(__file__).resolve().parents[1] / "superchart" / "pages" / f"{page}.py"
    app = AppTest.from_file(path).run()
    assert not app.exception
    if page == "moex_bonds_zo":
        app.sidebar.selectbox[1].select("RUB").run()
        assert not app.exception
    price, turnover = render.call_args.args[0]
    candles = price["series"][0]["data"]
    bars = turnover["series"][0]["data"]
    dates = [c["time"] for c in candles]
    assert dates == sorted(set(dates)) == [bar["time"] for bar in bars]
    assert [bar["value"] for bar in bars] == [10, 20, 30, 40]
    assert all(bar["color"] for bar in bars)
    assert candles[-1]["close"] == (99 if page == "moex_bonds_zo" else 18)
