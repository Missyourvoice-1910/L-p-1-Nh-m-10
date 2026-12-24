"""Thu thập giá thực 5 mã cổ phiếu Việt Nam (Yahoo Finance), đẩy vào Redpanda và lưu lịch sử tick."""
import json
import time
from datetime import datetime, timezone

import yfinance as yf
from kafka import KafkaProducer

from config import (
    EMIT_INTERVAL_SECONDS,
    KAFKA_BOOTSTRAP,
    STOCKS,
    TOPIC_TICKS,
    YF_POLL_SECONDS,
)
from storage import init_db, insert_raw_ticks


def fetch_latest_quotes() -> dict:
    """Lấy giá gần nhất (VND) và khối lượng thật từ Yahoo Finance."""
    quotes = {}
    for symbol, meta in STOCKS.items():
        yf_symbol = meta["yf_ticker"]
        try:
            ticker = yf.Ticker(yf_symbol)
            hist = ticker.history(period="1d", interval="1m", auto_adjust=False)
            timeframe = "1m"
            if hist.empty:
                hist = ticker.history(period="5d", interval="1d", auto_adjust=False)
                timeframe = "1d_last_close"
            if hist.empty:
                print(f"[WARN] Không có dữ liệu trả về cho {yf_symbol}")
                continue

            last_row = hist.iloc[-1]
            bar_time = hist.index[-1]
            bar_time_str = bar_time.isoformat() if hasattr(bar_time, "isoformat") else str(bar_time)

            quotes[symbol] = {
                "symbol": symbol,
                "price": round(float(last_row["Close"]), 2),
                "volume": int(last_row["Volume"]) if last_row["Volume"] == last_row["Volume"] else 0,
                "source": f"yahoo_finance ({timeframe})",
                "market_bar_time": bar_time_str,
            }
        except Exception as exc:
            print(f"[YF ERROR] {yf_symbol}: {exc}")
    return quotes


def create_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
        acks="all",
        retries=3,
    )


def main():
    init_db()
    print(f"Kết nối Redpanda tại {KAFKA_BOOTSTRAP} -> topic '{TOPIC_TICKS}'")
    print(f"Danh sách 5 mã: {', '.join(STOCKS.keys())} | Poll API: {YF_POLL_SECONDS}s | Phát tick: {EMIT_INTERVAL_SECONDS}s")
    producer = create_producer()

    cached_quotes = {}
    last_fetch = 0.0
    tick_buffer = []
    last_flush_db = time.monotonic()

    try:
        while True:
            now_mono = time.monotonic()
            if not cached_quotes or (now_mono - last_fetch >= YF_POLL_SECONDS):
                fresh = fetch_latest_quotes()
                if fresh:
                    cached_quotes.update(fresh)
                    last_fetch = now_mono
                    print(f"[SYNC] Đã cập nhật giá thật từ Yahoo Finance cho {len(fresh)} mã.")

            now_iso = datetime.now(timezone.utc).isoformat()
            for symbol, quote in cached_quotes.items():
                payload = {**quote, "event_time": now_iso}
                producer.send(TOPIC_TICKS, key=symbol, value=payload)
                tick_buffer.append({**payload, "ingested_at": now_iso})
                print(
                    f"[TICK -> {TOPIC_TICKS}] {symbol:<4} | "
                    f"{payload['price']:>10,.0f} VND | vol={payload['volume']:>10,} | "
                    f"src={payload['source']}"
                )

            producer.flush()

            if tick_buffer and (now_mono - last_flush_db >= 10.0):
                insert_raw_ticks(tick_buffer)
                tick_buffer.clear()
                last_flush_db = now_mono

            time.sleep(EMIT_INTERVAL_SECONDS)
    except KeyboardInterrupt:
        print("\nĐang lưu nốt tick còn lại và dừng producer...")
        if tick_buffer:
            insert_raw_ticks(tick_buffer)
    finally:
        producer.close()


if __name__ == "__main__":
    main()
