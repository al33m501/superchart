"""Shared daily, weekly and monthly charts for MOEX bonds."""

import os
from pathlib import Path
import re

import pandas as pd
import streamlit as st
from dotenv import load_dotenv
from streamlit_lightweight_charts import renderLightweightCharts


TIMEFRAMES = {
    "Daily": (252, None),
    "Weekly": (252 * 5, "W-FRI"),
    "Monthly": (252 * 15, pd.offsets.MonthEnd()),
}
PRICE_COLUMNS = {
    "YTM": ["open_YTM", "high_YTM", "low_YTM", "last_YTM"],
    "RUB": ["px_RUB_open", "px_RUB_high", "px_RUB_low", "px_RUB_last"],
}
OHLC = ["open", "high", "low", "close"]
BULL = "rgba(38,166,154,0.9)"
BEAR = "rgba(239,83,80,0.9)"


def prepare_candles(history, chart_type, timeframe):
    rows, frequency = TIMEFRAMES[timeframe]
    data = history[PRICE_COLUMNS[chart_type] + ["value"]].apply(pd.to_numeric, errors="coerce")
    data.columns = OHLC + ["value"]
    data.index = pd.to_datetime(data.index, errors="coerce").normalize()
    data = data.loc[data.index.notna()].replace([float("inf"), -float("inf")], float("nan")).dropna()

    # A repeated daily snapshot must count only once, including in turnover sums.
    data = data.loc[~data.index.duplicated(keep="last")].sort_index().tail(rows)
    if data.empty:
        return data

    if chart_type == "YTM":
        # The source records yields at the price high/low, reversing the yield range.
        bounds = data[["high", "low"]]
        data["high"] = bounds.max(axis=1)
        data["low"] = bounds.min(axis=1)

    if frequency is not None:
        last_day = data.index[-1]
        data = data.resample(frequency).agg({
            "open": "first", "high": "max", "low": "min", "close": "last", "value": "sum",
        }).dropna()
        data = data.rename(index={data.index[-1]: last_day})
    return data


def render_candlestick_chart(data, key):
    data = data.assign(time=data.index.strftime("%Y-%m-%d"))
    data["color"] = [BULL if close >= opening else BEAR
                     for opening, close in zip(data["open"], data["close"])]
    chart_options = {
        "handleScroll": False,
        "handleScale": False,
        "layout": {"background": {"type": "solid", "color": "white"}, "textColor": "black"},
        "grid": {"vertLines": {"color": "rgba(197,203,206,0.5)"},
                 "horzLines": {"color": "rgba(197,203,206,0.5)"}},
        "crosshair": {"mode": 0},
        "priceScale": {"borderColor": "rgba(197,203,206,0.8)"},
        "timeScale": {"borderColor": "rgba(197,203,206,0.8)", "barSpacing": 15},
    }
    renderLightweightCharts([
        {
            "chart": dict(chart_options, height=550),
            "series": [{
                "type": "Candlestick",
                "data": data[["time"] + OHLC].to_dict("records"),
                "options": {
                    "upColor": BULL, "downColor": BEAR, "borderVisible": False,
                    "wickUpColor": BULL, "wickDownColor": BEAR,
                },
            }],
        },
        {
            "chart": dict(chart_options, height=100),
            "series": [{
                "type": "Histogram",
                "data": data[["time", "value", "color"]].to_dict("records"),
                "options": {"priceFormat": {"type": "volume"}},
            }],
        },
    ], key=key)


def show_bond_page(*, zo=False):
    load_dotenv()
    st.set_page_config(page_title="Superchart", page_icon="📈", layout="wide")
    st.markdown("<style>#MainMenu {visibility: hidden;}</style>", unsafe_allow_html=True)
    st.sidebar.subheader("📈 Superchart")
    data_dir = Path(os.getenv("PATH_TO_DATA_FOLDER") or Path(__file__).resolve().parents[1] / "data")
    ticker_file = "ticker_list_zo_bonds.p" if zo else "ticker_list_bonds.p"
    tickers = pd.read_pickle(data_dir / ticker_file)
    ticker = st.sidebar.selectbox("Select asset:", tickers.to_list())
    chart_type = st.sidebar.selectbox("Select YTM or RUB:", ["YTM", "RUB"]) if zo else "YTM"
    st.subheader(re.sub(r"\([^)]*\)", "", ticker).strip())
    updated = st.empty()
    timeframe = st.selectbox("Select timeframe:", list(TIMEFRAMES))
    history = pd.read_pickle(data_dir / "base_dict_bonds.p")[ticker]
    data = prepare_candles(history, chart_type, timeframe)
    if data.empty:
        st.warning("No trading data available for this bond.")
        return
    updated.markdown(f"Price updated at: **{data.index[-1]:%Y-%m-%d}**")
    render_candlestick_chart(data, key=f"bonds_{ticker}_{chart_type}_{timeframe}")
