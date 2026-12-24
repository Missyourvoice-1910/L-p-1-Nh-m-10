"""Crawler tải dữ liệu lịch sử OHLCV thật (01/2023 – 12/2026) & nội phiên từ Yahoo Finance."""
import argparse
from datetime import datetime, timedelta, timezone
from typing import List

import pandas as pd
import yfinance as yf

from config import HISTORY_END_DATE, HISTORY_START_DATE, STOCKS
from storage import (
    export_all_csvs,
    init_db,
    upsert_historical_prices,
    upsert_intraday_prices,
)


def compute_rsi(close: pd.Series, period: int = 14) -> pd.Series:
    delta = close.diff()
    gain = delta.clip(lower=0.0)
    loss = (-delta).clip(lower=0.0)
    avg_gain = gain.ewm(alpha=1 / period, min_periods=period, adjust=False).mean()
    avg_loss = loss.ewm(alpha=1 / period, min_periods=period, adjust=False).mean()
    rs = avg_gain / avg_loss.replace(0, pd.NA)
    return 100.0 - (100.0 / (1.0 + rs))


def normalize_df(df: pd.DataFrame) -> pd.DataFrame:
    if df is None or df.empty:
        return pd.DataFrame()
    out = df.copy()
    if isinstance(out.columns, pd.MultiIndex):
        out.columns = [col[0] for col in out.columns]
    return out


def fetch_daily_history(symbol: str, yf_ticker: str, start_date: str, end_date: str) -> List[dict]:
    end_plus = (datetime.strptime(end_date, "%Y-%m-%d") + timedelta(days=1)).strftime("%Y-%m-%d")
    ticker = yf.Ticker(yf_ticker)
    hist = normalize_df(ticker.history(start=start_date, end=end_plus, interval="1d", auto_adjust=False))
    if hist.empty:
        print(f"[WARN] Không lấy được dữ liệu ngày cho {yf_ticker}")
        return []

    hist = hist.dropna(subset=["Open", "High", "Low", "Close"]).copy()
    hist["daily_return_pct"] = hist["Close"].pct_change() * 100.0
    hist["ma20"] = hist["Close"].rolling(20).mean()
    hist["ma50"] = hist["Close"].rolling(50).mean()
    hist["vol_ma20"] = hist["Volume"].rolling(20).mean()
    hist["rsi14"] = compute_rsi(hist["Close"], 14)
    std20 = hist["Close"].rolling(20).std()
    hist["bb_upper"] = hist["ma20"] + 2.0 * std20
    hist["bb_lower"] = hist["ma20"] - 2.0 * std20

    fetched_at = datetime.now(timezone.utc).isoformat()
    rows = []
    for idx_ts, r in hist.iterrows():
        trade_date = idx_ts.strftime("%Y-%m-%d") if hasattr(idx_ts, "strftime") else str(idx_ts)[:10]
        rows.append(
            {
                "symbol": symbol,
                "trade_date": trade_date,
                "open": round(float(r["Open"]), 2),
                "high": round(float(r["High"]), 2),
                "low": round(float(r["Low"]), 2),
                "close": round(float(r["Close"]), 2),
                "volume": int(r["Volume"]) if pd.notna(r["Volume"]) else 0,
                "dividends": round(float(r.get("Dividends", 0.0) or 0.0), 4),
                "stock_splits": round(float(r.get("Stock Splits", 0.0) or 0.0), 4),
                "daily_return_pct": round(float(r["daily_return_pct"]), 4) if pd.notna(r["daily_return_pct"]) else None,
                "ma20": round(float(r["ma20"]), 2) if pd.notna(r["ma20"]) else None,
                "ma50": round(float(r["ma50"]), 2) if pd.notna(r["ma50"]) else None,
                "vol_ma20": round(float(r["vol_ma20"]), 2) if pd.notna(r["vol_ma20"]) else None,
                "rsi14": round(float(r["rsi14"]), 2) if pd.notna(r["rsi14"]) else None,
                "bb_upper": round(float(r["bb_upper"]), 2) if pd.notna(r["bb_upper"]) else None,
                "bb_lower": round(float(r["bb_lower"]), 2) if pd.notna(r["bb_lower"]) else None,
                "source": f"yahoo_finance ({yf_ticker}, 1d)",
                "fetched_at": fetched_at,
            }
        )
    return rows


def fetch_intraday(symbol: str, yf_ticker: str, period: str, interval: str) -> List[dict]:
    ticker = yf.Ticker(yf_ticker)
    hist = normalize_df(ticker.history(period=period, interval=interval, auto_adjust=False))
    if hist.empty:
        return []
    hist = hist.dropna(subset=["Open", "High", "Low", "Close"]).copy()
    fetched_at = datetime.now(timezone.utc).isoformat()
    rows = []
    for idx_ts, r in hist.iterrows():
        bar_time = idx_ts.isoformat() if hasattr(idx_ts, "isoformat") else str(idx_ts)
        rows.append(
            {
                "symbol": symbol,
                "interval_tf": interval,
                "bar_time": bar_time,
                "open": round(float(r["Open"]), 2),
                "high": round(float(r["High"]), 2),
                "low": round(float(r["Low"]), 2),
                "close": round(float(r["Close"]), 2),
                "volume": int(r["Volume"]) if pd.notna(r["Volume"]) else 0,
                "source": f"yahoo_finance ({yf_ticker}, {interval})",
                "fetched_at": fetched_at,
            }
        )
    return rows


def crawl_all(start_date: str = HISTORY_START_DATE, end_date: str = HISTORY_END_DATE) -> dict:
    init_db()
    total_daily = 0
    total_intraday = 0
    print(f"=== Bắt đầu thu thập dữ liệu lịch sử ({start_date} -> {end_date}) ===")

    for symbol, meta in STOCKS.items():
        yf_ticker = meta["yf_ticker"]
        daily_rows = fetch_daily_history(symbol, yf_ticker, start_date, end_date)
        n_daily = upsert_historical_prices(daily_rows)
        total_daily += n_daily

        rows_5m = fetch_intraday(symbol, yf_ticker, period="60d", interval="5m")
        rows_1m = fetch_intraday(symbol, yf_ticker, period="7d", interval="1m")
        n_intra = upsert_intraday_prices(rows_5m + rows_1m)
        total_intraday += n_intra

        print(
            f"[OK] {symbol:<4} ({yf_ticker}): {n_daily:>4} phiên ngày | "
            f"{len(rows_5m):>4} nến 5m | {len(rows_1m):>4} nến 1m"
        )

    csv_counts = export_all_csvs()
    print("=== Đã lưu SQLite + xuất CSV hoàn tất ===")
    for k, v in csv_counts.items():
        print(f"  - {k}: {v} dòng")
    return {"daily": total_daily, "intraday": total_intraday, "csv_counts": csv_counts}


def main():
    parser = argparse.ArgumentParser(description="Thu thập dữ liệu lịch sử OHLCV 5 mã cổ phiếu Việt Nam")
    parser.add_argument("--start", default=HISTORY_START_DATE, help="Ngày bắt đầu (YYYY-MM-DD)")
    parser.add_argument("--end", default=HISTORY_END_DATE, help="Ngày kết thúc (YYYY-MM-DD)")
    args = parser.parse_args()
    crawl_all(args.start, args.end)


if __name__ == "__main__":
    main()
