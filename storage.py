"""Quản lý lưu trữ dữ liệu song song SQLite (data/vn_stock_warehouse.db) và CSV (data/csv/*.csv)."""
import csv
import sqlite3
from pathlib import Path
from typing import Dict, Iterable, List, Optional

import pandas as pd

from config import (
    CSV_FLINK_AGG,
    CSV_HISTORICAL,
    CSV_INTRADAY,
    CSV_RAW_TICKS,
    CSV_VERIFIED_NEWS,
    DB_PATH,
)

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS historical_prices (
    symbol TEXT NOT NULL,
    trade_date TEXT NOT NULL,
    open REAL NOT NULL,
    high REAL NOT NULL,
    low REAL NOT NULL,
    close REAL NOT NULL,
    volume INTEGER NOT NULL,
    dividends REAL DEFAULT 0,
    stock_splits REAL DEFAULT 0,
    daily_return_pct REAL,
    ma20 REAL,
    ma50 REAL,
    vol_ma20 REAL,
    rsi14 REAL,
    bb_upper REAL,
    bb_lower REAL,
    source TEXT NOT NULL,
    fetched_at TEXT NOT NULL,
    PRIMARY KEY (symbol, trade_date)
);

CREATE TABLE IF NOT EXISTS intraday_prices (
    symbol TEXT NOT NULL,
    interval_tf TEXT NOT NULL,
    bar_time TEXT NOT NULL,
    open REAL NOT NULL,
    high REAL NOT NULL,
    low REAL NOT NULL,
    close REAL NOT NULL,
    volume INTEGER NOT NULL,
    source TEXT NOT NULL,
    fetched_at TEXT NOT NULL,
    PRIMARY KEY (symbol, interval_tf, bar_time)
);

CREATE TABLE IF NOT EXISTS raw_stock_ticks (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    symbol TEXT NOT NULL,
    price REAL NOT NULL,
    volume INTEGER NOT NULL,
    source TEXT NOT NULL,
    market_bar_time TEXT,
    event_time TEXT NOT NULL,
    ingested_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS flink_stream_agg (
    symbol TEXT NOT NULL,
    window_size TEXT NOT NULL,
    window_end TEXT NOT NULL,
    open_price REAL NOT NULL,
    high_price REAL NOT NULL,
    low_price REAL NOT NULL,
    close_price REAL NOT NULL,
    volume_sum INTEGER NOT NULL,
    change_pct REAL NOT NULL,
    ticks INTEGER NOT NULL,
    saved_at TEXT NOT NULL,
    PRIMARY KEY (symbol, window_size, window_end)
);

CREATE TABLE IF NOT EXISTS verified_news_sentiment (
    news_hash TEXT PRIMARY KEY,
    symbol TEXT NOT NULL,
    title TEXT NOT NULL,
    summary TEXT,
    source_name TEXT NOT NULL,
    source_domain TEXT NOT NULL,
    verification_tier TEXT NOT NULL,
    event_category TEXT NOT NULL,
    url TEXT NOT NULL,
    published_at TEXT,
    published_date_vn TEXT,
    model_name TEXT NOT NULL,
    sentiment TEXT NOT NULL,
    prob_pos REAL NOT NULL,
    prob_neu REAL NOT NULL,
    prob_neg REAL NOT NULL,
    sentiment_score REAL NOT NULL,
    confidence REAL NOT NULL,
    signal_label TEXT NOT NULL,
    impact_channel TEXT NOT NULL,
    expected_order_flow TEXT NOT NULL,
    mapped_trade_date TEXT,
    price_t_minus_1 REAL,
    price_t0_open REAL,
    price_t0_close REAL,
    ret_t0_pct REAL,
    ret_t1_pct REAL,
    ret_t3_pct REAL,
    vol_ratio_t0 REAL,
    impact_match TEXT,
    fetched_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_hist_symbol_date ON historical_prices(symbol, trade_date);
CREATE INDEX IF NOT EXISTS idx_intraday_sym_tf ON intraday_prices(symbol, interval_tf, bar_time);
CREATE INDEX IF NOT EXISTS idx_flink_sym_win ON flink_stream_agg(symbol, window_size, window_end);
CREATE INDEX IF NOT EXISTS idx_news_sym_pub ON verified_news_sentiment(symbol, published_date_vn);
"""


def get_connection(db_path: Optional[Path] = None) -> sqlite3.Connection:
    target = Path(db_path) if db_path else DB_PATH
    target.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(target), timeout=15)
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.row_factory = sqlite3.Row
    return conn


def init_db(db_path: Optional[Path] = None) -> None:
    with get_connection(db_path) as conn:
        conn.executescript(SCHEMA_SQL)
        conn.commit()


def export_table_to_csv(table_name: str, csv_path: Path, order_by: str = "", db_path: Optional[Path] = None) -> int:
    init_db(db_path)
    csv_path.parent.mkdir(parents=True, exist_ok=True)
    query = f"SELECT * FROM {table_name}"
    if order_by:
        query += f" ORDER BY {order_by}"
    with get_connection(db_path) as conn:
        df = pd.read_sql_query(query, conn)
    df.to_csv(csv_path, index=False, encoding="utf-8-sig")
    return len(df)


def append_raw_tick_csv(row: Dict) -> None:
    CSV_RAW_TICKS.parent.mkdir(parents=True, exist_ok=True)
    file_exists = CSV_RAW_TICKS.exists() and CSV_RAW_TICKS.stat().st_size > 0
    fields = ["symbol", "price", "volume", "source", "market_bar_time", "event_time", "ingested_at"]
    with open(CSV_RAW_TICKS, "a", newline="", encoding="utf-8-sig") as f:
        writer = csv.DictWriter(f, fieldnames=fields)
        if not file_exists:
            writer.writeheader()
        writer.writerow({k: row.get(k, "") for k in fields})


def insert_raw_ticks(rows: Iterable[Dict], db_path: Optional[Path] = None) -> int:
    rows = list(rows)
    if not rows:
        return 0
    init_db(db_path)
    sql = """
        INSERT INTO raw_stock_ticks
        (symbol, price, volume, source, market_bar_time, event_time, ingested_at)
        VALUES (:symbol, :price, :volume, :source, :market_bar_time, :event_time, :ingested_at)
    """
    with get_connection(db_path) as conn:
        conn.executemany(sql, rows)
        conn.commit()
    for row in rows:
        append_raw_tick_csv(row)
    return len(rows)


def upsert_flink_agg(rows: Iterable[Dict], db_path: Optional[Path] = None, sync_csv: bool = False) -> int:
    rows = list(rows)
    if not rows:
        return 0
    init_db(db_path)
    sql = """
        INSERT INTO flink_stream_agg
        (symbol, window_size, window_end, open_price, high_price, low_price, close_price,
         volume_sum, change_pct, ticks, saved_at)
        VALUES (:symbol, :window_size, :window_end, :open_price, :high_price, :low_price, :close_price,
                :volume_sum, :change_pct, :ticks, :saved_at)
        ON CONFLICT(symbol, window_size, window_end) DO UPDATE SET
            open_price=excluded.open_price,
            high_price=excluded.high_price,
            low_price=excluded.low_price,
            close_price=excluded.close_price,
            volume_sum=excluded.volume_sum,
            change_pct=excluded.change_pct,
            ticks=excluded.ticks,
            saved_at=excluded.saved_at
    """
    with get_connection(db_path) as conn:
        conn.executemany(sql, rows)
        conn.commit()
    if sync_csv:
        export_table_to_csv("flink_stream_agg", CSV_FLINK_AGG, "window_end DESC, symbol ASC", db_path)
    return len(rows)


def upsert_historical_prices(rows: Iterable[Dict], db_path: Optional[Path] = None) -> int:
    rows = list(rows)
    if not rows:
        return 0
    init_db(db_path)
    sql = """
        INSERT INTO historical_prices
        (symbol, trade_date, open, high, low, close, volume, dividends, stock_splits,
         daily_return_pct, ma20, ma50, vol_ma20, rsi14, bb_upper, bb_lower, source, fetched_at)
        VALUES (:symbol, :trade_date, :open, :high, :low, :close, :volume, :dividends, :stock_splits,
                :daily_return_pct, :ma20, :ma50, :vol_ma20, :rsi14, :bb_upper, :bb_lower, :source, :fetched_at)
        ON CONFLICT(symbol, trade_date) DO UPDATE SET
            open=excluded.open,
            high=excluded.high,
            low=excluded.low,
            close=excluded.close,
            volume=excluded.volume,
            dividends=excluded.dividends,
            stock_splits=excluded.stock_splits,
            daily_return_pct=excluded.daily_return_pct,
            ma20=excluded.ma20,
            ma50=excluded.ma50,
            vol_ma20=excluded.vol_ma20,
            rsi14=excluded.rsi14,
            bb_upper=excluded.bb_upper,
            bb_lower=excluded.bb_lower,
            source=excluded.source,
            fetched_at=excluded.fetched_at
    """
    with get_connection(db_path) as conn:
        conn.executemany(sql, rows)
        conn.commit()
    return len(rows)


def upsert_intraday_prices(rows: Iterable[Dict], db_path: Optional[Path] = None) -> int:
    rows = list(rows)
    if not rows:
        return 0
    init_db(db_path)
    sql = """
        INSERT INTO intraday_prices
        (symbol, interval_tf, bar_time, open, high, low, close, volume, source, fetched_at)
        VALUES (:symbol, :interval_tf, :bar_time, :open, :high, :low, :close, :volume, :source, :fetched_at)
        ON CONFLICT(symbol, interval_tf, bar_time) DO UPDATE SET
            open=excluded.open,
            high=excluded.high,
            low=excluded.low,
            close=excluded.close,
            volume=excluded.volume,
            source=excluded.source,
            fetched_at=excluded.fetched_at
    """
    with get_connection(db_path) as conn:
        conn.executemany(sql, rows)
        conn.commit()
    return len(rows)


def upsert_verified_news(rows: Iterable[Dict], db_path: Optional[Path] = None) -> int:
    rows = list(rows)
    if not rows:
        return 0
    init_db(db_path)
    sql = """
        INSERT INTO verified_news_sentiment
        (news_hash, symbol, title, summary, source_name, source_domain, verification_tier,
         event_category, url, published_at, published_date_vn, model_name, sentiment,
         prob_pos, prob_neu, prob_neg, sentiment_score, confidence, signal_label,
         impact_channel, expected_order_flow, mapped_trade_date, price_t_minus_1,
         price_t0_open, price_t0_close, ret_t0_pct, ret_t1_pct, ret_t3_pct,
         vol_ratio_t0, impact_match, fetched_at)
        VALUES
        (:news_hash, :symbol, :title, :summary, :source_name, :source_domain, :verification_tier,
         :event_category, :url, :published_at, :published_date_vn, :model_name, :sentiment,
         :prob_pos, :prob_neu, :prob_neg, :sentiment_score, :confidence, :signal_label,
         :impact_channel, :expected_order_flow, :mapped_trade_date, :price_t_minus_1,
         :price_t0_open, :price_t0_close, :ret_t0_pct, :ret_t1_pct, :ret_t3_pct,
         :vol_ratio_t0, :impact_match, :fetched_at)
        ON CONFLICT(news_hash) DO UPDATE SET
            summary=excluded.summary,
            model_name=excluded.model_name,
            sentiment=excluded.sentiment,
            prob_pos=excluded.prob_pos,
            prob_neu=excluded.prob_neu,
            prob_neg=excluded.prob_neg,
            sentiment_score=excluded.sentiment_score,
            confidence=excluded.confidence,
            signal_label=excluded.signal_label,
            impact_channel=excluded.impact_channel,
            expected_order_flow=excluded.expected_order_flow,
            mapped_trade_date=excluded.mapped_trade_date,
            price_t_minus_1=excluded.price_t_minus_1,
            price_t0_open=excluded.price_t0_open,
            price_t0_close=excluded.price_t0_close,
            ret_t0_pct=excluded.ret_t0_pct,
            ret_t1_pct=excluded.ret_t1_pct,
            ret_t3_pct=excluded.ret_t3_pct,
            vol_ratio_t0=excluded.vol_ratio_t0,
            impact_match=excluded.impact_match,
            fetched_at=excluded.fetched_at
    """
    with get_connection(db_path) as conn:
        conn.executemany(sql, rows)
        conn.commit()
    return len(rows)


def export_all_csvs(db_path: Optional[Path] = None) -> Dict[str, int]:
    return {
        "historical_prices": export_table_to_csv("historical_prices", CSV_HISTORICAL, "symbol ASC, trade_date ASC", db_path),
        "intraday_prices": export_table_to_csv("intraday_prices", CSV_INTRADAY, "symbol ASC, interval_tf ASC, bar_time ASC", db_path),
        "raw_stock_ticks": export_table_to_csv("raw_stock_ticks", CSV_RAW_TICKS, "id DESC", db_path),
        "flink_stream_agg": export_table_to_csv("flink_stream_agg", CSV_FLINK_AGG, "window_end DESC, symbol ASC", db_path),
        "verified_news_sentiment": export_table_to_csv("verified_news_sentiment", CSV_VERIFIED_NEWS, "published_at DESC, symbol ASC", db_path),
    }


def get_warehouse_stats(db_path: Optional[Path] = None) -> List[Dict]:
    init_db(db_path)
    tables = [
        ("historical_prices", "trade_date", CSV_HISTORICAL, "Giá lịch sử OHLCV ngày + chỉ báo kỹ thuật (MA20, MA50, RSI14, BB)"),
        ("intraday_prices", "bar_time", CSV_INTRADAY, "Giá nội phiên (1m trong 7 ngày, 5m trong 60 ngày gần nhất)"),
        ("raw_stock_ticks", "event_time", CSV_RAW_TICKS, "Nhật ký bản tin thô đẩy vào Redpanda topic stock-ticks"),
        ("flink_stream_agg", "window_end", CSV_FLINK_AGG, "Dữ liệu cửa sổ Apache Flink (1s, 10s, 1m) từ stock-agg"),
        ("verified_news_sentiment", "published_date_vn", CSV_VERIFIED_NEWS, "Tin tức kiểm chứng + điểm FinBERT/PhoBERT + đối chiếu tác động giá"),
    ]
    stats = []
    with get_connection(db_path) as conn:
        for table, time_col, csv_path, desc in tables:
            row = conn.execute(
                f"SELECT COUNT(*) AS cnt, MIN({time_col}) AS min_t, MAX({time_col}) AS max_t FROM {table}"
            ).fetchone()
            stats.append(
                {
                    "Bảng SQLite": table,
                    "Mô tả": desc,
                    "Số dòng": int(row["cnt"] or 0),
                    "Từ mốc": row["min_t"] or "—",
                    "Đến mốc": row["max_t"] or "—",
                    "File CSV": f"data/csv/{csv_path.name}",
                }
            )
    return stats


def load_historical_df(symbol: Optional[str] = None, db_path: Optional[Path] = None) -> pd.DataFrame:
    init_db(db_path)
    with get_connection(db_path) as conn:
        if symbol:
            return pd.read_sql_query(
                "SELECT * FROM historical_prices WHERE symbol = ? ORDER BY trade_date ASC",
                conn,
                params=(symbol,),
            )
        return pd.read_sql_query("SELECT * FROM historical_prices ORDER BY symbol ASC, trade_date ASC", conn)


def load_intraday_df(symbol: str, interval_tf: str = "5m", db_path: Optional[Path] = None) -> pd.DataFrame:
    init_db(db_path)
    with get_connection(db_path) as conn:
        return pd.read_sql_query(
            "SELECT * FROM intraday_prices WHERE symbol = ? AND interval_tf = ? ORDER BY bar_time ASC",
            conn,
            params=(symbol, interval_tf),
        )


def load_news_df(symbol: Optional[str] = None, db_path: Optional[Path] = None) -> pd.DataFrame:
    init_db(db_path)
    with get_connection(db_path) as conn:
        if symbol:
            return pd.read_sql_query(
                "SELECT * FROM verified_news_sentiment WHERE symbol = ? ORDER BY published_at DESC",
                conn,
                params=(symbol,),
            )
        return pd.read_sql_query(
            "SELECT * FROM verified_news_sentiment ORDER BY published_at DESC, symbol ASC",
            conn,
        )


def load_flink_agg_df(symbol: Optional[str] = None, window_size: Optional[str] = None, limit: int = 300, db_path: Optional[Path] = None) -> pd.DataFrame:
    init_db(db_path)
    clauses = []
    params = []
    if symbol:
        clauses.append("symbol = ?")
        params.append(symbol)
    if window_size:
        clauses.append("window_size = ?")
        params.append(window_size)
    where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
    sql = f"SELECT * FROM flink_stream_agg {where} ORDER BY window_end DESC LIMIT ?"
    params.append(limit)
    with get_connection(db_path) as conn:
        df = pd.read_sql_query(sql, conn, params=tuple(params))
    return df.iloc[::-1].reset_index(drop=True) if not df.empty else df
