"""Dashboard khoa học phân tích cổ phiếu Việt Nam, luồng 1s/10s/1m & tác động tin tức kiểm chứng."""
import json
from datetime import datetime, timedelta, time as dt_time, timezone
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from plotly.subplots import make_subplots
import streamlit as st
from kafka import KafkaConsumer

from config import (
    CSV_FLINK_AGG,
    CSV_HISTORICAL,
    CSV_VERIFIED_NEWS,
    HISTORY_END_DATE,
    HISTORY_START_DATE,
    KAFKA_BOOTSTRAP,
    OFFICIAL_RSS_FEEDS,
    STOCKS,
    STREAM_WINDOWS,
    SYMBOLS,
    TOPIC_AGG,
    TRUSTED_NEWS_DOMAINS,
)
from historical_crawler import crawl_all
from storage import (
    export_all_csvs,
    get_warehouse_stats,
    init_db,
    load_flink_agg_df,
    load_historical_df,
    load_intraday_df,
    load_news_df,
    upsert_flink_agg,
)

VN_TZ = ZoneInfo("Asia/Ho_Chi_Minh")

st.set_page_config(
    page_title="VNQuant Stream Terminal — Phân tích Cổ phiếu & Tin tức Kiểm chứng",
    page_icon="📊",
    layout="wide",
    initial_sidebar_state="expanded",
)

st.markdown(
    """
    <style>
    .stApp { background-color: #0B1220; color: #E2E8F0; }
    section[data-testid="stSidebar"] { background-color: #0F172A; border-right: 1px solid #1E293B; }
    .terminal-header {
        background: linear-gradient(135deg, #0F172A 0%, #172554 60%, #0F2942 100%);
        border: 1px solid #1E3A5F;
        border-radius: 12px;
        padding: 18px 22px;
        margin-bottom: 16px;
    }
    .terminal-title { font-size: 1.55rem; font-weight: 700; color: #F8FAFC; letter-spacing: -0.02em; margin: 0; }
    .terminal-sub { font-size: 0.88rem; color: #94A3B8; margin-top: 6px; margin-bottom: 0; }
    .badge { display: inline-block; padding: 3px 10px; border-radius: 999px; font-size: 0.74rem; font-weight: 600; margin-right: 6px; margin-top: 8px; }
    .badge-live { background: rgba(0,200,150,0.16); color: #34D399; border: 1px solid rgba(52,211,153,0.4); }
    .badge-off { background: rgba(245,158,11,0.16); color: #FBBF24; border: 1px solid rgba(251,191,36,0.4); }
    .badge-info { background: rgba(56,189,248,0.15); color: #7DD3FC; border: 1px solid rgba(125,211,252,0.35); }
    .badge-bull { background: rgba(0,200,150,0.16); color: #34D399; border: 1px solid rgba(52,211,153,0.4); }
    .badge-bear { background: rgba(255,77,109,0.16); color: #FB7185; border: 1px solid rgba(251,113,133,0.4); }
    .badge-neut { background: rgba(148,163,184,0.16); color: #CBD5E1; border: 1px solid rgba(148,163,184,0.4); }
    .kpi-card { background-color: #111A2E; border: 1px solid #1E293B; border-radius: 10px; padding: 12px 14px; height: 100%; }
    .kpi-label { font-size: 0.74rem; color: #94A3B8; text-transform: uppercase; letter-spacing: 0.04em; }
    .kpi-value { font-size: 1.26rem; font-weight: 700; color: #F8FAFC; font-family: ui-monospace, SFMono-Regular, Menlo, monospace; margin-top: 2px; }
    .kpi-delta-pos { font-size: 0.80rem; font-weight: 600; color: #34D399; font-family: ui-monospace, monospace; }
    .kpi-delta-neg { font-size: 0.80rem; font-weight: 600; color: #FB7185; font-family: ui-monospace, monospace; }
    .kpi-delta-neu { font-size: 0.80rem; font-weight: 600; color: #94A3B8; font-family: ui-monospace, monospace; }
    .flow-box {
        background-color: #0F172A;
        border-left: 4px solid #38BDF8;
        border-top: 1px solid #1E293B;
        border-right: 1px solid #1E293B;
        border-bottom: 1px solid #1E293B;
        border-radius: 6px;
        padding: 14px 16px;
        margin-bottom: 12px;
    }
    .impact-step { background-color: #111A2E; border: 1px solid #1E293B; border-radius: 8px; padding: 12px 14px; height: 100%; }
    .impact-step-num { font-size: 0.72rem; color: #38BDF8; font-weight: 700; text-transform: uppercase; letter-spacing: 0.05em; }
    .impact-step-title { font-size: 0.94rem; font-weight: 600; color: #F8FAFC; margin: 4px 0 6px 0; }
    .impact-step-desc { font-size: 0.83rem; color: #CBD5E1; line-height: 1.45; }
    div[data-testid="stTabs"] button { font-weight: 600; color: #CBD5E1; }
    div[data-testid="stTabs"] button[aria-selected="true"] { color: #38BDF8 !important; border-bottom-color: #38BDF8 !important; }
    </style>
    """,
    unsafe_allow_html=True,
)

init_db()


def hose_session_status():
    now_vn = datetime.now(VN_TZ)
    wd = now_vn.weekday()
    t = now_vn.time()
    is_open = wd < 5 and ((dt_time(9, 0) <= t <= dt_time(11, 30)) or (dt_time(13, 0) <= t <= dt_time(14, 45)))
    if is_open:
        return True, f"HOSE ĐANG KHỚP LỆNH ({now_vn.strftime('%H:%M')} GMT+7)"
    return False, f"NGOÀI GIỜ HOSE ({now_vn.strftime('%d/%m %H:%M')} GMT+7) — Giá đóng cửa gần nhất"


def format_vnd(val):
    if val is None or (isinstance(val, float) and np.isnan(val)):
        return "—"
    return f"{float(val):,.0f} ₫"


def get_or_create_consumer():
    if "kafka_consumer" not in st.session_state:
        st.session_state.kafka_consumer = KafkaConsumer(
            TOPIC_AGG,
            bootstrap_servers=KAFKA_BOOTSTRAP,
            auto_offset_reset="latest",
            enable_auto_commit=False,
            value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        )
    return st.session_state.kafka_consumer


def poll_stock_agg():
    try:
        consumer = get_or_create_consumer()
        records = consumer.poll(timeout_ms=250, max_records=250)
        new_rows = []
        now_iso = datetime.now(timezone.utc).isoformat()
        for _tp, msgs in records.items():
            for msg in msgs:
                if isinstance(msg.value, dict) and {"symbol", "window_size", "window_end"}.issubset(msg.value.keys()):
                    new_rows.append(msg.value)
        if new_rows:
            st.session_state.price_history.extend(new_rows)
            st.session_state.price_history = st.session_state.price_history[-2500:]
            db_payload = [
                {
                    "symbol": str(r["symbol"]),
                    "window_size": str(r["window_size"]),
                    "window_end": str(r["window_end"]),
                    "open_price": float(r.get("open_price", 0.0)),
                    "high_price": float(r.get("high_price", 0.0)),
                    "low_price": float(r.get("low_price", 0.0)),
                    "close_price": float(r.get("close_price", 0.0)),
                    "volume_sum": int(r.get("volume_sum", 0)),
                    "change_pct": float(r.get("change_pct", 0.0)),
                    "ticks": int(r.get("ticks", 0)),
                    "saved_at": now_iso,
                }
                for r in new_rows
            ]
            last_sync = st.session_state.get("last_agg_csv_sync", 0.0)
            now_ts = datetime.now(timezone.utc).timestamp()
            sync_csv = (now_ts - last_sync) >= 15.0
            upsert_flink_agg(db_payload, sync_csv=sync_csv)
            if sync_csv:
                st.session_state.last_agg_csv_sync = now_ts
        return None
    except Exception as exc:
        st.session_state.pop("kafka_consumer", None)
        return str(exc)


def build_stock_candlestick_chart(
    df: pd.DataFrame,
    symbol: str,
    title: str,
    time_col: str = "trade_date",
    show_ma: bool = True,
    show_bb: bool = True,
    show_rsi: bool = True,
    news_markers_df: pd.DataFrame = None,
    is_intraday: bool = False,
) -> go.Figure:
    rows = 3 if show_rsi and "rsi14" in df.columns and df["rsi14"].notna().any() else 2
    row_heights = [0.60, 0.20, 0.20] if rows == 3 else [0.74, 0.26]
    subplot_titles = (
        [title, "Khối lượng giao dịch (Volume) & MA20", "Chỉ báo động lượng RSI (14)"]
        if rows == 3
        else [title, "Khối lượng giao dịch (Volume)"]
    )

    fig = make_subplots(
        rows=rows,
        cols=1,
        shared_xaxes=True,
        vertical_spacing=0.04,
        row_heights=row_heights,
        subplot_titles=subplot_titles,
    )

    x_vals = df[time_col].astype(str) if is_intraday else pd.to_datetime(df[time_col])

    fig.add_trace(
        go.Candlestick(
            x=x_vals,
            open=df["open"],
            high=df["high"],
            low=df["low"],
            close=df["close"],
            name=f"{symbol} OHLC",
            increasing=dict(line=dict(color="#00C896", width=1.1), fillcolor="#00C896"),
            decreasing=dict(line=dict(color="#FF4D6D", width=1.1), fillcolor="#FF4D6D"),
            hoverinfo="x+y+text",
        ),
        row=1,
        col=1,
    )

    if show_bb and {"bb_upper", "bb_lower"}.issubset(df.columns) and df["bb_upper"].notna().any():
        fig.add_trace(
            go.Scatter(
                x=x_vals,
                y=df["bb_upper"],
                name="BB Upper (20,2)",
                line=dict(color="rgba(148, 163, 184, 0.45)", width=1, dash="dot"),
                hoverinfo="skip",
            ),
            row=1,
            col=1,
        )
        fig.add_trace(
            go.Scatter(
                x=x_vals,
                y=df["bb_lower"],
                name="BB Lower (20,2)",
                line=dict(color="rgba(148, 163, 184, 0.45)", width=1, dash="dot"),
                fill="tonexty",
                fillcolor="rgba(56, 189, 248, 0.06)",
                hoverinfo="skip",
            ),
            row=1,
            col=1,
        )

    if show_ma and "ma20" in df.columns and df["ma20"].notna().any():
        fig.add_trace(
            go.Scatter(x=x_vals, y=df["ma20"], name="MA20", line=dict(color="#F59E0B", width=1.5)),
            row=1,
            col=1,
        )
    if show_ma and "ma50" in df.columns and df["ma50"].notna().any():
        fig.add_trace(
            go.Scatter(x=x_vals, y=df["ma50"], name="MA50", line=dict(color="#38BDF8", width=1.5)),
            row=1,
            col=1,
        )

    if news_markers_df is not None and not news_markers_df.empty and not is_intraday:
        valid_dates = set(df["trade_date"].astype(str))
        ev = news_markers_df[news_markers_df["mapped_trade_date"].isin(valid_dates)].copy()
        if not ev.empty:
            merged = ev.merge(
                df[["trade_date", "high", "low"]],
                left_on="mapped_trade_date",
                right_on="trade_date",
                how="left",
            )
            for label, color, sym_shape, offset_col, mult in [
                ("positive", "#34D399", "triangle-up", "low", 0.975),
                ("negative", "#FB7185", "triangle-down", "high", 1.025),
                ("neutral", "#CBD5E1", "circle", "high", 1.018),
            ]:
                sub_ev = merged[merged["sentiment"] == label]
                if not sub_ev.empty:
                    fig.add_trace(
                        go.Scatter(
                            x=pd.to_datetime(sub_ev["mapped_trade_date"]),
                            y=sub_ev[offset_col] * mult,
                            mode="markers",
                            name=f"Tin kiểm chứng ({label})",
                            marker=dict(color=color, size=10, symbol=sym_shape, line=dict(color="#0B1220", width=1)),
                            text=sub_ev.apply(
                                lambda r: (
                                    f"<b>[{r['event_category']}]</b> {str(r['title'])[:75]}...<br>"
                                    f"Nguồn: {r['source_name']} | Điểm S: {r['sentiment_score']:+.3f}<br>"
                                    f"T0: {r['ret_t0_pct']:+.2f}% | Khớp: {r['impact_match']}"
                                    if pd.notna(r.get("ret_t0_pct"))
                                    else f"<b>[{r['event_category']}]</b> {str(r['title'])[:75]}...<br>"
                                         f"Nguồn: {r['source_name']} | Điểm S: {r['sentiment_score']:+.3f}"
                                ),
                                axis=1,
                            ),
                            hovertemplate="%{text}<extra></extra>",
                        ),
                        row=1,
                        col=1,
                    )

    vol_colors = np.where(df["close"] >= df["open"], "rgba(0, 200, 150, 0.72)", "rgba(255, 77, 109, 0.72)")
    fig.add_trace(
        go.Bar(x=x_vals, y=df["volume"], name="Volume", marker_color=vol_colors, showlegend=False),
        row=2,
        col=1,
    )
    if "vol_ma20" in df.columns and df["vol_ma20"].notna().any():
        fig.add_trace(
            go.Scatter(
                x=x_vals,
                y=df["vol_ma20"],
                name="Vol MA20",
                line=dict(color="#FBBF24", width=1.2, dash="dash"),
            ),
            row=2,
            col=1,
        )

    if rows == 3:
        fig.add_trace(
            go.Scatter(x=x_vals, y=df["rsi14"], name="RSI (14)", line=dict(color="#A78BFA", width=1.6)),
            row=3,
            col=1,
        )
        fig.add_hline(y=70, line_dash="dash", line_color="rgba(251, 113, 133, 0.55)", row=3, col=1)
        fig.add_hline(y=30, line_dash="dash", line_color="rgba(52, 211, 153, 0.55)", row=3, col=1)
        fig.update_yaxes(range=[0, 100], row=3, col=1, title_text="RSI")

    fig.update_layout(
        template="plotly_dark",
        paper_bgcolor="#111A2E",
        plot_bgcolor="#0B1220",
        height=680 if rows == 3 else 560,
        margin=dict(l=12, r=12, t=42, b=16),
        xaxis_rangeslider_visible=False,
        hovermode="x unified",
        legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1, font=dict(size=11)),
        font=dict(color="#E2E8F0", size=12),
    )

    if not is_intraday:
        fig.update_xaxes(rangebreaks=[dict(bounds=["sat", "mon"])], gridcolor="#1E293B", showspikes=True, spikemode="across")
    else:
        fig.update_xaxes(gridcolor="#1E293B", nticks=10)

    fig.update_yaxes(gridcolor="#1E293B", side="right", row=1, col=1, tickformat=",.0f", title_text="VND")
    fig.update_yaxes(gridcolor="#1E293B", side="right", row=2, col=1, title_text="KL")
    if rows == 3:
        fig.update_yaxes(gridcolor="#1E293B", side="right", row=3, col=1)
    return fig


def build_stream_candle_chart(stream_df: pd.DataFrame, symbol: str, window_label: str) -> go.Figure:
    fig = make_subplots(
        rows=2,
        cols=1,
        shared_xaxes=True,
        vertical_spacing=0.06,
        row_heights=[0.70, 0.30],
        subplot_titles=[
            f"Biểu đồ nến luồng trực tiếp — {symbol} (Cửa sổ Apache Flink: {window_label})",
            "Khối lượng tổng hợp cửa sổ (volume_sum)",
        ],
    )
    inc = stream_df["close_price"] >= stream_df["open_price"]
    colors = np.where(inc, "rgba(0,200,150,0.75)", "rgba(255,77,109,0.75)")

    fig.add_trace(
        go.Candlestick(
            x=stream_df["window_end"],
            open=stream_df["open_price"],
            high=stream_df["high_price"],
            low=stream_df["low_price"],
            close=stream_df["close_price"],
            name=f"{symbol} ({window_label})",
            increasing=dict(line=dict(color="#00C896", width=1.4), fillcolor="#00C896"),
            decreasing=dict(line=dict(color="#FF4D6D", width=1.4), fillcolor="#FF4D6D"),
        ),
        row=1,
        col=1,
    )
    fig.add_trace(
        go.Scatter(
            x=stream_df["window_end"],
            y=stream_df["close_price"],
            mode="lines",
            name="Giá khớp đóng cửa sổ",
            line=dict(color="#38BDF8", width=1.3, dash="dot"),
        ),
        row=1,
        col=1,
    )
    fig.add_trace(
        go.Bar(x=stream_df["window_end"], y=stream_df["volume_sum"], marker_color=colors, name="Volume"),
        row=2,
        col=1,
    )
    fig.update_layout(
        template="plotly_dark",
        paper_bgcolor="#111A2E",
        plot_bgcolor="#0B1220",
        height=400,
        margin=dict(l=12, r=12, t=38, b=16),
        xaxis_rangeslider_visible=False,
        hovermode="x unified",
        showlegend=False,
    )
    fig.update_xaxes(gridcolor="#1E293B", nticks=8)
    fig.update_yaxes(gridcolor="#1E293B", side="right", tickformat=",.0f", row=1, col=1)
    fig.update_yaxes(gridcolor="#1E293B", side="right", row=2, col=1)
    return fig


def kpi_html(label: str, value: str, delta_text: str = "", delta_kind: str = "neu") -> str:
    cls = {"pos": "kpi-delta-pos", "neg": "kpi-delta-neg"}.get(delta_kind, "kpi-delta-neu")
    return (
        f'<div class="kpi-card">'
        f'<div class="kpi-label">{label}</div>'
        f'<div class="kpi-value">{value}</div>'
        f'<div class="{cls}">{delta_text}</div>'
        f'</div>'
    )


# ---------------------------------------------------------------------------
# Sidebar Controls
# ---------------------------------------------------------------------------
st.sidebar.markdown("### 🎛️ Bảng điều khiển Phân tích")
selected_symbol = st.sidebar.selectbox(
    "Chọn mã cổ phiếu (HOSE)",
    SYMBOLS,
    format_func=lambda s: f"{s} — {STOCKS[s]['sector']}",
)
selected_window = st.sidebar.radio(
    "Mốc dữ liệu gần thời gian thực (Flink)",
    STREAM_WINDOWS,
    index=1,
    horizontal=True,
    help="Ba cửa sổ không chồng lấp TUMBLE được Apache Flink tính toán song song từ topic stock-ticks.",
)
chart_source = st.sidebar.radio(
    "Nguồn khung biểu đồ chứng khoán",
    ["Lịch sử ngày (01/2023 – 12/2026)", "Nội phiên 5m (60 ngày)", "Nội phiên 1m (7 ngày)"],
    index=0,
)
lookback_option = st.sidebar.selectbox(
    "Khoảng hiển thị (biểu đồ ngày)",
    ["3 tháng", "6 tháng", "1 năm", "2 năm", "Toàn bộ (01/2023 – 12/2026)"],
    index=1,
)
show_ma = st.sidebar.checkbox("Hiển thị MA20 & MA50", value=True)
show_bb = st.sidebar.checkbox("Hiển thị Bollinger Bands (20, 2)", value=True)
show_rsi = st.sidebar.checkbox("Hiển thị chỉ báo RSI (14)", value=True)
show_news_pins = st.sidebar.checkbox("Ghim tin tức kiểm chứng lên nến", value=True)
refresh_sec = st.sidebar.slider("Tốc độ cập nhật luồng live (giây)", 2, 15, 3)

st.sidebar.divider()
if st.sidebar.button("🔄 Cập nhật dữ liệu lịch sử & xuất CSV", width="stretch"):
    with st.spinner("Đang tải dữ liệu thật từ Yahoo Finance (01/2023 – 12/2026)..."):
        crawl_all(HISTORY_START_DATE, HISTORY_END_DATE)
    st.sidebar.success("Đã cập nhật SQLite + CSV thành công!")
    st.rerun()

if st.sidebar.button("🧹 Xóa bộ đệm luồng trên RAM", width="stretch"):
    st.session_state.price_history = []
    st.rerun()

# ---------------------------------------------------------------------------
# Header Banner
# ---------------------------------------------------------------------------
is_open, session_text = hose_session_status()
session_badge = f'<span class="badge badge-live">● {session_text}</span>' if is_open else f'<span class="badge badge-off">● {session_text}</span>'
st.markdown(
    f"""
    <div class="terminal-header">
        <p class="terminal-title">📊 VNQuant Stream Terminal — Phân tích Cổ phiếu &amp; Tin tức Kiểm chứng</p>
        <p class="terminal-sub">
            Hệ thống Streaming + NLP Tài chính: Yahoo Finance (.VN) → Redpanda → Apache Flink (1s / 10s / 1m)
            + RSS Chính thống (CafeF / Vietstock / VnExpress / Whitelist) &amp; FinBERT / PhoBERT → SQLite &amp; CSV
        </p>
        {session_badge}
        <span class="badge badge-info">Kho lịch sử: {HISTORY_START_DATE} → {HISTORY_END_DATE}</span>
        <span class="badge badge-info">Cửa sổ Flink: 1s | 10s | 1m</span>
    </div>
    """,
    unsafe_allow_html=True,
)

if "price_history" not in st.session_state:
    st.session_state.price_history = []

all_hist_df = load_historical_df()
all_news_df = load_news_df()
sym_hist_df = all_hist_df[all_hist_df["symbol"] == selected_symbol].copy() if not all_hist_df.empty else pd.DataFrame()
sym_news_df = all_news_df[all_news_df["symbol"] == selected_symbol].copy() if not all_news_df.empty else pd.DataFrame()

tab1, tab2, tab3, tab4 = st.tabs(
    [
        "📈 Biểu đồ Chứng khoán & Luồng 1s/10s/1m",
        "📰 Tin tức Kiểm chứng & Tác động Lệnh giá",
        "🔬 So sánh & Kiểm định 5 mã",
        "🗄️ Nguồn dữ liệu, Quy trình & Lưu trữ (CSV/DB)",
    ]
)

with tab1:
    st.markdown("#### 1. Tổng quan thị trường — 5 mã cổ phiếu đại diện HOSE")
    kcols = st.columns(5)
    for idx, sym in enumerate(SYMBOLS):
        sub = all_hist_df[all_hist_df["symbol"] == sym] if not all_hist_df.empty else pd.DataFrame()
        if not sub.empty:
            last_r = sub.iloc[-1]
            ret = float(last_r["daily_return_pct"]) if pd.notna(last_r["daily_return_pct"]) else 0.0
            kind = "pos" if ret > 0 else ("neg" if ret < 0 else "neu")
            vol_ma = float(last_r["vol_ma20"]) if pd.notna(last_r["vol_ma20"]) and last_r["vol_ma20"] > 0 else 0
            vol_x = (float(last_r["volume"]) / vol_ma) if vol_ma > 0 else 1.0
            kcols[idx].markdown(
                kpi_html(
                    f"{sym} • {STOCKS[sym]['sector']}",
                    format_vnd(last_r["close"]),
                    f"{ret:+.2f}% | KL: {vol_x:.2f}x MA20 ({last_r['trade_date']})",
                    kind,
                ),
                unsafe_allow_html=True,
            )
        else:
            kcols[idx].markdown(
                kpi_html(sym, "Chưa tải dữ liệu", "Chạy historical_crawler.py", "neu"),
                unsafe_allow_html=True,
            )

    st.markdown("")

    if chart_source == "Lịch sử ngày (01/2023 – 12/2026)":
        if sym_hist_df.empty:
            st.warning(
                "Chưa có dữ liệu lịch sử trong SQLite. Bấm nút **Cập nhật dữ liệu lịch sử & xuất CSV** "
                "ở thanh bên trái hoặc chạy `python historical_crawler.py`."
            )
        else:
            days_map = {"3 tháng": 65, "6 tháng": 130, "1 năm": 252, "2 năm": 504}
            plot_df = sym_hist_df.tail(days_map[lookback_option]).copy() if lookback_option in days_map else sym_hist_df.copy()

            last_row = sym_hist_df.iloc[-1]
            prev_close = float(sym_hist_df.iloc[-2]["close"]) if len(sym_hist_df) >= 2 else float(last_row["open"])
            chg_pct = (float(last_row["close"]) - prev_close) / prev_close * 100.0 if prev_close > 0 else 0.0
            vol_ratio = (
                float(last_row["volume"]) / float(last_row["vol_ma20"])
                if pd.notna(last_row["vol_ma20"]) and float(last_row["vol_ma20"]) > 0
                else 1.0
            )
            ret_period = (
                (float(plot_df.iloc[-1]["close"]) - float(plot_df.iloc[0]["close"])) / float(plot_df.iloc[0]["close"]) * 100.0
                if len(plot_df) > 1
                else 0.0
            )

            sc = st.columns(6)
            sc[0].markdown(kpi_html("Đóng cửa gần nhất", format_vnd(last_row["close"]), f"{chg_pct:+.2f}% vs phiên trước", "pos" if chg_pct >= 0 else "neg"), unsafe_allow_html=True)
            sc[1].markdown(kpi_html("Mở / Cao / Thấp", f"{last_row['open']:,.0f}", f"H: {last_row['high']:,.0f} | L: {last_row['low']:,.0f}", "neu"), unsafe_allow_html=True)
            sc[2].markdown(kpi_html("Khối lượng phiên", f"{int(last_row['volume']):,}", f"{vol_ratio:.2f}x trung bình 20 phiên", "pos" if vol_ratio >= 1.2 else "neu"), unsafe_allow_html=True)
            sc[3].markdown(kpi_html("RSI (14)", f"{last_row['rsi14']:.1f}" if pd.notna(last_row["rsi14"]) else "—", "Quá mua >70 | Quá bán <30", "neu"), unsafe_allow_html=True)
            sc[4].markdown(kpi_html("Biên độ Bollinger", f"{last_row['bb_upper']:,.0f}" if pd.notna(last_row["bb_upper"]) else "—", f"Lower: {last_row['bb_lower']:,.0f}" if pd.notna(last_row["bb_lower"]) else "—", "neu"), unsafe_allow_html=True)
            sc[5].markdown(kpi_html(f"Hiệu suất {lookback_option}", f"{ret_period:+.2f}%", f"Phiên cuối: {last_row['trade_date']}", "pos" if ret_period >= 0 else "neg"), unsafe_allow_html=True)

            st.markdown("")
            fig_main = build_stock_candlestick_chart(
                plot_df,
                selected_symbol,
                title=f"{selected_symbol} — {STOCKS[selected_symbol]['name']} | Biểu đồ Nến Nhật ({lookback_option})",
                time_col="trade_date",
                show_ma=show_ma,
                show_bb=show_bb,
                show_rsi=show_rsi,
                news_markers_df=sym_news_df if show_news_pins else None,
                is_intraday=False,
            )
            st.plotly_chart(fig_main, width="stretch", config={"displayModeBar": True, "scrollZoom": True})
            st.caption(
                "Chú thích ghim tin tức trên biểu đồ: ▲ xanh = tin tích cực (đặt dưới đáy nến) | "
                "▼ đỏ = tin tiêu cực (đặt trên đỉnh nến) | ● xám = tin trung tính. Di chuột lên từng ghim để xem tác động T0."
            )
    else:
        tf = "5m" if "5m" in chart_source else "1m"
        intra_df = load_intraday_df(selected_symbol, tf)
        if intra_df.empty:
            st.warning(f"Chưa có dữ liệu nội phiên `{tf}` cho {selected_symbol}. Chạy `python historical_crawler.py` để tải.")
        else:
            intra_df["short_time"] = pd.to_datetime(intra_df["bar_time"]).dt.tz_convert(VN_TZ).dt.strftime("%d/%m %H:%M")
            intra_df["ma20"] = intra_df["close"].rolling(20).mean()
            intra_df["vol_ma20"] = intra_df["volume"].rolling(20).mean()
            plot_intra = intra_df.tail(180).copy()
            fig_intra = build_stock_candlestick_chart(
                plot_intra,
                selected_symbol,
                title=f"{selected_symbol} — Biểu đồ Nội phiên {tf} (180 nến gần nhất, GMT+7)",
                time_col="short_time",
                show_ma=show_ma,
                show_bb=False,
                show_rsi=False,
                is_intraday=True,
            )
            st.plotly_chart(fig_intra, width="stretch", config={"displayModeBar": True, "scrollZoom": True})

    st.divider()
    st.markdown(f"#### 2. Luồng dữ liệu gần thời gian thực (Redpanda → Apache Flink) — Mốc `{selected_window}`")

    @st.fragment(run_every=timedelta(seconds=refresh_sec))
    def render_flink_stream_panel():
        err = poll_stock_agg()
        if err:
            st.warning(f"Chưa kết nối được Redpanda (`{KAFKA_BOOTSTRAP}` / topic `{TOPIC_AGG}`): {err}. Đang hiển thị dữ liệu lưu gần nhất từ SQLite (nếu có).")

        live_df = pd.DataFrame(st.session_state.price_history)
        if live_df.empty:
            live_df = load_flink_agg_df(selected_symbol, selected_window, limit=80)

        stream_cols = st.columns(5)
        for i, sym in enumerate(SYMBOLS):
            if not live_df.empty and {"symbol", "window_size"}.issubset(live_df.columns):
                sub = live_df[(live_df["symbol"] == sym) & (live_df["window_size"] == selected_window)]
            else:
                sub = pd.DataFrame()
            if not sub.empty:
                r = sub.iloc[-1]
                chg = float(r["change_pct"])
                stream_cols[i].markdown(
                    kpi_html(
                        f"{sym} ({selected_window})",
                        format_vnd(r["close_price"]),
                        f"{chg:+.3f}% | ticks={int(r['ticks'])} | {str(r['window_end'])[-8:]}",
                        "pos" if chg > 0 else ("neg" if chg < 0 else "neu"),
                    ),
                    unsafe_allow_html=True,
                )
            else:
                stream_cols[i].markdown(
                    kpi_html(f"{sym} ({selected_window})", "Đang chờ...", "Bật producer.py & flink_job.py", "neu"),
                    unsafe_allow_html=True,
                )

        if not live_df.empty and {"symbol", "window_size", "window_end", "close_price"}.issubset(live_df.columns):
            sym_stream = (
                live_df[(live_df["symbol"] == selected_symbol) & (live_df["window_size"] == selected_window)]
                .drop_duplicates(subset=["window_end"], keep="last")
                .tail(60)
                .copy()
            )
            if not sym_stream.empty:
                st.plotly_chart(
                    build_stream_candle_chart(sym_stream, selected_symbol, selected_window),
                    width="stretch",
                    config={"displayModeBar": False},
                )
                with st.expander(f"Xem 10 cửa sổ {selected_window} mới nhất từ Apache Flink (đã lưu SQLite)"):
                    cols_show = ["window_end", "open_price", "high_price", "low_price", "close_price", "volume_sum", "change_pct", "ticks"]
                    avail = [c for c in cols_show if c in sym_stream.columns]
                    st.dataframe(sym_stream[avail].tail(10).iloc[::-1], hide_index=True, width="stretch")
            else:
                st.info(f"Chưa có cửa sổ `{selected_window}` cho **{selected_symbol}**. (Mốc `1m` cần đợi đủ 60 giây đầu tiên để Flink đóng cửa sổ.)")
        else:
            st.info(
                "Đang chờ bản tin từ topic `stock-agg`. Đảm bảo `docker compose start`, "
                "`python producer.py` và `python flink_job.py` đang chạy song song."
            )

    render_flink_stream_panel()

with tab2:
    st.markdown("#### 1. Cơ chế truyền dẫn: Một tin tức kiểm chứng tác động tới lệnh & giá cổ phiếu như thế nào?")
    st.markdown(
        """
        <div class="flow-box">
            <strong>Mô hình 4 bước (Market Microstructure &amp; Financial NLP — Trả lời vấn đáp):</strong>
            Thay vì chỉ liệt kê bài báo, hệ thống lọc <em>tin tức đã kiểm chứng nguồn phát hành</em>, lượng hóa xác suất cảm xúc,
            suy luận hướng dịch chuyển <strong>dòng lệnh mua/bán (Order-Flow Imbalance — OFI)</strong> trên sổ lệnh HOSE và
            <strong>đối chiếu trực tiếp với biến động giá T0, T+1, T+3 thực tế</strong>.
        </div>
        """,
        unsafe_allow_html=True,
    )
    sc1, sc2, sc3, sc4 = st.columns(4)
    sc1.markdown(
        '<div class="impact-step"><div class="impact-step-num">Bước 1 • Kiểm chứng &amp; Sự kiện</div>'
        '<div class="impact-step-title">Xác thực nguồn &amp; phân loại</div>'
        '<div class="impact-step-desc">Chỉ nhận tin từ <strong>RSS chính thống (CafeF, Vietstock, VnExpress)</strong> hoặc báo chí trong whitelist uy tín. Phân loại thành KQKD, Cổ tức, M&amp;A, Giao dịch nội bộ/ngoại, Vĩ mô, Pháp lý.</div></div>',
        unsafe_allow_html=True,
    )
    sc2.markdown(
        '<div class="impact-step"><div class="impact-step-num">Bước 2 • Lượng hóa NLP</div>'
        '<div class="impact-step-title">Chấm điểm FinBERT / PhoBERT</div>'
        '<div class="impact-step-desc">Tính phân phối xác suất [P<sub>pos</sub>, P<sub>neu</sub>, P<sub>neg</sub>] và điểm ròng <strong>S = P<sub>pos</sub> − P<sub>neg</sub> ∈ [-1, +1]</strong>. Ngưỡng: Bullish (&gt; +0.15), Bearish (&lt; -0.15), Neutral.</div></div>',
        unsafe_allow_html=True,
    )
    sc3.markdown(
        '<div class="impact-step"><div class="impact-step-num">Bước 3 • Tác động sổ lệnh</div>'
        '<div class="impact-step-title">Dòng lệnh chủ động (OFI)</div>'
        '<div class="impact-step-desc"><strong>Tin tốt</strong> → lệnh Mua chủ động (MP/LO ăn Ask) áp đảo → OFI &gt; 0 đẩy giá lên.<br><strong>Tin xấu</strong> → lệnh Bán chủ động (MP/LO đập Bid) tăng → OFI &lt; 0 ép giá giảm. Tin ngoài giờ (sau 14:45) phản ứng tại <strong>ATO phiên kế tiếp</strong>.</div></div>',
        unsafe_allow_html=True,
    )
    sc4.markdown(
        '<div class="impact-step"><div class="impact-step-num">Bước 4 • Đối chiếu thực nghiệm</div>'
        '<div class="impact-step-title">Event Study T0, T+1, T+3</div>'
        '<div class="impact-step-desc">Đo lợi suất Close-to-Close (bao gồm gap ATO) và tỷ lệ đột biến <strong>Vol<sub>T0</sub> / MA20(Vol)</strong>. Phát hiện cả hiện tượng <em>"tin ra là bán" (priced-in)</em> khi giá đi ngược kỳ vọng.</div></div>',
        unsafe_allow_html=True,
    )

    st.divider()
    st.markdown(f"#### 2. Kho tin tức kiểm chứng & Đối chiếu tác động lệnh giá — **{selected_symbol}**")

    if sym_news_df.empty:
        st.warning(
            "Chưa có dữ liệu tin tức kiểm chứng trong SQLite. Hãy chạy:\n\n"
            "- Tiếng Việt (RSS trực tiếp CafeF/Vietstock/VnExpress + PhoBERT): `python news_sentiment.py --mode phobert --once`\n"
            "- Hoặc tiếng Anh (FinBERT + whitelist báo quốc tế/VN): `python news_sentiment.py --mode finbert --once`"
        )
    else:
        fcol1, fcol2, fcol3 = st.columns([1.4, 1.3, 1.3])
        tiers = ["Tất cả"] + sorted(sym_news_df["verification_tier"].dropna().unique().tolist())
        sel_tier = fcol1.selectbox("Mức độ kiểm chứng nguồn", tiers)
        sel_sent = fcol2.selectbox("Sắc thái cảm xúc", ["Tất cả", "positive", "neutral", "negative"])
        sel_cat = fcol3.selectbox("Nhóm sự kiện tài chính", ["Tất cả"] + sorted(sym_news_df["event_category"].dropna().unique().tolist()))

        filt_news = sym_news_df.copy()
        if sel_tier != "Tất cả":
            filt_news = filt_news[filt_news["verification_tier"] == sel_tier]
        if sel_sent != "Tất cả":
            filt_news = filt_news[filt_news["sentiment"] == sel_sent]
        if sel_cat != "Tất cả":
            filt_news = filt_news[filt_news["event_category"] == sel_cat]

        avg_s = float(filt_news["sentiment_score"].mean()) if not filt_news.empty else 0.0
        eval_rows = filt_news[filt_news["ret_t0_pct"].notna()] if not filt_news.empty else pd.DataFrame()
        hit_rows = eval_rows[eval_rows["impact_match"].astype(str).str.startswith("Khớp")] if not eval_rows.empty else pd.DataFrame()
        hit_rate = (len(hit_rows) / len(eval_rows) * 100.0) if not eval_rows.empty else None
        avg_vol_x = float(eval_rows["vol_ratio_t0"].dropna().mean()) if not eval_rows.empty and eval_rows["vol_ratio_t0"].notna().any() else None

        m1, m2, m3, m4 = st.columns(4)
        sig_text = "Bullish" if avg_s > 0.15 else ("Bearish" if avg_s < -0.15 else "Neutral")
        m1.markdown(kpi_html("Tín hiệu tổng hợp", sig_text, f"Điểm S TB: {avg_s:+.4f}", "pos" if avg_s > 0.15 else ("neg" if avg_s < -0.15 else "neu")), unsafe_allow_html=True)
        m2.markdown(kpi_html("Số tin đã kiểm chứng", f"{len(filt_news)}", f"Nguồn duy nhất: {filt_news['source_domain'].nunique() if not filt_news.empty else 0} domain", "neu"), unsafe_allow_html=True)
        m3.markdown(kpi_html("Tỷ lệ khớp chiều T0", f"{hit_rate:.1f}%" if hit_rate is not None else "Chờ dữ liệu", f"Trên {len(eval_rows)} tin đã có phiên T0", "pos" if (hit_rate or 0) >= 55 else "neu"), unsafe_allow_html=True)
        m4.markdown(kpi_html("Đột biến KL phiên tin", f"{avg_vol_x:.2f}x MA20" if avg_vol_x is not None else "—", "Ngưỡng dòng lệnh mạnh > 1.30x", "pos" if (avg_vol_x or 0) >= 1.3 else "neu"), unsafe_allow_html=True)

        st.markdown("")
        c_left, c_right = st.columns([1.0, 1.4])
        if not filt_news.empty:
            with c_left:
                dist = filt_news["sentiment"].value_counts().reset_index()
                dist.columns = ["sentiment", "count"]
                fig_dist = px.bar(
                    dist,
                    x="sentiment",
                    y="count",
                    color="sentiment",
                    color_discrete_map={"positive": "#00C896", "neutral": "#94A3B8", "negative": "#FF4D6D"},
                    title="Phân bố sắc thái tin tức kiểm chứng",
                )
                fig_dist.update_layout(template="plotly_dark", paper_bgcolor="#111A2E", plot_bgcolor="#0B1220", height=320, showlegend=False)
                st.plotly_chart(fig_dist, width="stretch")

            with c_right:
                valid_scatter = filt_news[filt_news["ret_t0_pct"].notna()].copy()
                if not valid_scatter.empty:
                    fig_sc = px.scatter(
                        valid_scatter,
                        x="sentiment_score",
                        y="ret_t0_pct",
                        color="sentiment",
                        size=valid_scatter["vol_ratio_t0"].fillna(1.0).clip(0.5, 4.0) * 8,
                        hover_data=["title", "source_name", "mapped_trade_date", "event_category"],
                        color_discrete_map={"positive": "#00C896", "neutral": "#94A3B8", "negative": "#FF4D6D"},
                        title="Tương quan Điểm cảm xúc (S) vs Lợi suất thực tế T0 (%)",
                        labels={"sentiment_score": "Điểm cảm xúc S", "ret_t0_pct": "Lợi suất T0 (%)"},
                    )
                    fig_sc.add_vline(x=0, line_dash="dash", line_color="#475569")
                    fig_sc.add_hline(y=0, line_dash="dash", line_color="#475569")
                    fig_sc.update_layout(template="plotly_dark", paper_bgcolor="#111A2E", plot_bgcolor="#0B1220", height=320)
                    st.plotly_chart(fig_sc, width="stretch")
                else:
                    st.info("Các tin tức vừa phát sinh hôm nay / sau giờ đóng cửa → đang chờ dữ liệu giá phiên kế tiếp (T0) để vẽ tương quan.")

        st.markdown("**Bảng kiểm chứng tin tức & Kết quả đối chiếu T0 / T+1 / T+3:**")
        display_cols = [
            "published_date_vn",
            "source_name",
            "verification_tier",
            "event_category",
            "sentiment",
            "sentiment_score",
            "mapped_trade_date",
            "ret_t0_pct",
            "ret_t1_pct",
            "vol_ratio_t0",
            "impact_match",
            "title",
            "url",
        ]
        avail_news = [c for c in display_cols if c in filt_news.columns]
        st.dataframe(
            filt_news[avail_news],
            column_config={
                "url": st.column_config.LinkColumn("Nguồn gốc"),
                "published_date_vn": "Giờ đăng (GMT+7)",
                "source_name": "Nguồn phát hành",
                "verification_tier": "Mức xác thực",
                "event_category": "Nhóm sự kiện",
                "sentiment": "Sắc thái",
                "sentiment_score": st.column_config.NumberColumn("Điểm S", format="%+.3f"),
                "mapped_trade_date": "Phiên T0",
                "ret_t0_pct": st.column_config.NumberColumn("R(T0) %", format="%+.2f%%"),
                "ret_t1_pct": st.column_config.NumberColumn("R(T+1) %", format="%+.2f%%"),
                "vol_ratio_t0": st.column_config.NumberColumn("Vol/MA20", format="%.2fx"),
                "impact_match": "Đối chiếu chiều",
                "title": "Nội dung tin tức",
            },
            hide_index=True,
            width="stretch",
        )

        st.divider()
        st.markdown("#### 3. Giải thích chi tiết cơ chế tác động của 1 tin tức cụ thể lên lệnh giá")
        if not filt_news.empty:
            options = filt_news.index.tolist()
            chosen_idx = st.selectbox(
                "Chọn một tin tức để phân tích chi tiết cơ chế tác động lệnh mua/bán:",
                options,
                format_func=lambda i: f"[{filt_news.loc[i, 'published_date_vn'] or 'Mới'}] ({filt_news.loc[i, 'source_name']}) {str(filt_news.loc[i, 'title'])[:95]}",
            )
            item = filt_news.loc[chosen_idx]
            badge_cls = "badge-bull" if item["sentiment"] == "positive" else ("badge-bear" if item["sentiment"] == "negative" else "badge-neut")
            st.markdown(
                f"""
                <div class="flow-box">
                    <div style="font-size:1.02rem;font-weight:700;color:#F8FAFC;">{item['title']}</div>
                    <div style="margin-top:6px;">
                        <span class="badge {badge_cls}">{item['signal_label']} (S = {item['sentiment_score']:+.3f})</span>
                        <span class="badge badge-info">{item['event_category']}</span>
                        <span class="badge badge-info">{item['verification_tier']}</span>
                    </div>
                    <p style="font-size:0.86rem;color:#CBD5E1;margin-top:10px;margin-bottom:6px;">
                        <strong>Nguồn kiểm chứng:</strong> {item['source_name']} (<code>{item['source_domain']}</code>) —
                        Đăng lúc <strong>{item['published_date_vn'] or item['published_at']}</strong> |
                        <a href="{item['url']}" target="_blank" style="color:#38BDF8;">Mở nguồn gốc kiểm chứng ↗</a>
                    </p>
                    <p style="font-size:0.86rem;color:#CBD5E1;margin-bottom:6px;">
                        <strong>Xác suất mô hình ({item['model_name']}):</strong>
                        Positive = <code>{item['prob_pos']:.2%}</code> | Neutral = <code>{item['prob_neu']:.2%}</code> | Negative = <code>{item['prob_neg']:.2%}</code>
                    </p>
                    <p style="font-size:0.86rem;color:#CBD5E1;margin-bottom:6px;">
                        <strong>Kênh truyền dẫn định giá:</strong> {item['impact_channel']}
                    </p>
                    <p style="font-size:0.86rem;color:#E2E8F0;margin-bottom:0;">
                        <strong>Cơ chế tác động lên lệnh mua/bán (Order Flow):</strong> {item['expected_order_flow']}
                    </p>
                </div>
                """,
                unsafe_allow_html=True,
            )

            ic = st.columns(5)
            ic[0].markdown(kpi_html("Phiên áp dụng (T0)", str(item["mapped_trade_date"] or "Chờ ATO"), f"Giá T-1: {format_vnd(item['price_t_minus_1'])}", "neu"), unsafe_allow_html=True)
            ic[1].markdown(kpi_html("Giá Open → Close T0", format_vnd(item["price_t0_close"]), f"Open: {format_vnd(item['price_t0_open'])}", "neu"), unsafe_allow_html=True)
            r0 = item["ret_t0_pct"]
            ic[2].markdown(
                kpi_html(
                    "Lợi suất T0 (Close/T-1)",
                    f"{r0:+.2f}%" if pd.notna(r0) else "Chờ phiên",
                    f"T+1: {item['ret_t1_pct']:+.2f}%" if pd.notna(item["ret_t1_pct"]) else "T+1: Chờ",
                    "pos" if (pd.notna(r0) and r0 > 0) else ("neg" if (pd.notna(r0) and r0 < 0) else "neu"),
                ),
                unsafe_allow_html=True,
            )
            vr = item["vol_ratio_t0"]
            ic[3].markdown(kpi_html("Thanh khoản đột biến", f"{vr:.2f}x MA20" if pd.notna(vr) else "—", "Khối lượng phản ánh lực lệnh", "pos" if (pd.notna(vr) and vr >= 1.3) else "neu"), unsafe_allow_html=True)
            ic[4].markdown(kpi_html("Đánh giá đối chiếu", str(item["impact_match"]), "Thực nghiệm vs Dự báo NLP", "pos" if "Khớp" in str(item["impact_match"]) else "neu"), unsafe_allow_html=True)

with tab3:
    st.markdown("#### So sánh hiệu suất chuẩn hóa (Base = 100) & Tương quan 5 cổ phiếu (01/2023 – 12/2026)")
    if all_hist_df.empty:
        st.warning("Chưa có dữ liệu lịch sử để so sánh. Vui lòng chạy `python historical_crawler.py`.")
    else:
        piv = all_hist_df.pivot(index="trade_date", columns="symbol", values="close").dropna(how="all").sort_index()
        if not piv.empty:
            norm = (piv / piv.bfill().iloc[0]) * 100.0
            fig_norm = px.line(
                norm,
                title="Hiệu suất tích lũy chuẩn hóa từ 01/2023 (Base = 100 điểm)",
                labels={"value": "Chỉ số chuẩn hóa", "trade_date": "Ngày giao dịch", "symbol": "Mã CK"},
            )
            fig_norm.update_layout(template="plotly_dark", paper_bgcolor="#111A2E", plot_bgcolor="#0B1220", height=420, hovermode="x unified")
            st.plotly_chart(fig_norm, width="stretch")

            rets = piv.pct_change().dropna()
            c1, c2 = st.columns(2)
            with c1:
                corr = rets.corr().round(3)
                fig_corr = px.imshow(
                    corr,
                    text_auto=True,
                    color_continuous_scale="RdBu_r",
                    zmin=-1,
                    zmax=1,
                    title="Ma trận tương quan lợi suất ngày (Pearson)",
                )
                fig_corr.update_layout(template="plotly_dark", paper_bgcolor="#111A2E", height=360)
                st.plotly_chart(fig_corr, width="stretch")

            with c2:
                stats_rows = []
                for sym in SYMBOLS:
                    if sym not in rets.columns:
                        continue
                    r = rets[sym].dropna()
                    ann_ret = r.mean() * 252 * 100
                    ann_vol = r.std() * np.sqrt(252) * 100
                    sharpe = ann_ret / ann_vol if ann_vol > 0 else 0
                    sub_p = piv[sym].dropna()
                    mdd = ((sub_p / sub_p.cummax()) - 1).min() * 100
                    avg_news_s = (
                        all_news_df[all_news_df["symbol"] == sym]["sentiment_score"].mean()
                        if not all_news_df.empty
                        else 0.0
                    )
                    stats_rows.append(
                        {
                            "Mã": sym,
                            "Ngành": STOCKS[sym]["sector"],
                            "Lợi suất/năm (%)": round(ann_ret, 2),
                            "Biến động/năm (%)": round(ann_vol, 2),
                            "Sharpe (rf=0)": round(sharpe, 2),
                            "Max Drawdown (%)": round(mdd, 2),
                            "Cảm xúc TB (S)": round(float(avg_news_s), 3) if pd.notna(avg_news_s) else 0.0,
                        }
                    )
                st.markdown("**Chỉ số định lượng Rủi ro – Lợi suất & Cảm xúc 5 mã:**")
                st.dataframe(pd.DataFrame(stats_rows), hide_index=True, width="stretch")

with tab4:
    st.markdown("#### Kiểm chứng 4 điều kiện tiên quyết của bài toán Phân tích dữ liệu tài chính")
    p1, p2 = st.columns(2)
    with p1:
        st.markdown(
            f"""
            <div class="flow-box">
                <div class="impact-step-num">Điều kiện 1 • Nguồn dữ liệu</div>
                <div class="impact-step-title">Website, API &amp; Dataset cụ thể</div>
                <ul style="font-size:0.85rem;color:#CBD5E1;margin-bottom:0;">
                    <li><strong>Giá cổ phiếu HOSE (5 mã):</strong> <a href="https://finance.yahoo.com" target="_blank" style="color:#38BDF8;">Yahoo Finance</a> qua thư viện Python <code>yfinance</code> (<code>FPT.VN</code>, <code>VCB.VN</code>, <code>HPG.VN</code>, <code>VNM.VN</code>, <code>MWG.VN</code>).</li>
                    <li><strong>Tin tức kiểm chứng Tier 1 (RSS trực tiếp):</strong> <strong>CafeF</strong> (<code>thi-truong-chung-khoan.rss</code>, <code>doanh-nghiep.rss</code>), <strong>Vietstock</strong> (<code>co-phieu.rss</code>, <code>hoat-dong-kinh-doanh.rss</code>), <strong>VnExpress Kinh doanh</strong> (<code>kinh-doanh.rss</code>).</li>
                    <li><strong>Tin tức kiểm chứng Tier 2:</strong> Google News RSS lọc nghiêm ngặt theo whitelist <strong>{len(TRUSTED_NEWS_DOMAINS)} tên miền báo chí/tổ chức uy tín</strong>.</li>
                    <li><strong>Mô hình NLP:</strong> <code>ProsusAI/finbert</code> (tiếng Anh) hoặc <code>wonrax/phobert-base-vietnamese-sentiment</code> (tiếng Việt).</li>
                </ul>
            </div>
            <div class="flow-box">
                <div class="impact-step-num">Điều kiện 3 • Lưu trữ dữ liệu</div>
                <div class="impact-step-title">SQLite Warehouse + Xuất CSV song song</div>
                <ul style="font-size:0.85rem;color:#CBD5E1;margin-bottom:0;">
                    <li><strong>CSDL quan hệ:</strong> <code>data/vn_stock_warehouse.db</code> (SQLite WAL mode, 5 bảng chuẩn hóa có khóa chính chống trùng).</li>
                    <li><strong>File CSV UTF-8-BOM:</strong> <code>data/csv/</code> gồm 5 file tương ứng (mở trực tiếp bằng Excel hoặc Pandas).</li>
                    <li><strong>Bộ đệm nhanh:</strong> <code>sentiment_cache.json</code> cho luồng đọc nhẹ.</li>
                </ul>
            </div>
            """,
            unsafe_allow_html=True,
        )

    with p2:
        st.markdown(
            f"""
            <div class="flow-box">
                <div class="impact-step-num">Điều kiện 2 • Quy trình thu thập dữ liệu</div>
                <div class="impact-step-title">Crawler, API Key &amp; Tần suất cập nhật</div>
                <ul style="font-size:0.85rem;color:#CBD5E1;margin-bottom:0;">
                    <li><code>historical_crawler.py</code>: Tải OHLCV ngày + nội phiên 5m/1m, tính sẵn MA20, MA50, Bollinger, RSI14.</li>
                    <li><code>producer.py</code>: Polling Yahoo Finance mỗi <strong>5 giây</strong>, phát tick chuẩn hóa JSON mỗi <strong>1 giây</strong> vào Redpanda topic <code>stock-ticks</code>.</li>
                    <li><code>flink_job.py</code>: Apache Flink 2.3.1 gom cửa sổ <strong>1s, 10s, 1m</strong> ghi sang topic <code>stock-agg</code>.</li>
                    <li><code>news_sentiment.py</code>: Crawl RSS mỗi <strong>300 giây (5 phút)</strong>, khử trùng URL/tiêu đề, chấm điểm NLP &amp; đối chiếu T0/T+1/T+3.</li>
                    <li><strong>API Key:</strong> Yahoo Finance &amp; các RSS công khai <strong>KHÔNG yêu cầu API key</strong> (mở rộng API có khóa qua <code>.env</code>).</li>
                </ul>
            </div>
            <div class="flow-box">
                <div class="impact-step-num">Điều kiện 4 • Thời gian thu thập dữ liệu</div>
                <div class="impact-step-title">Phạm vi thời gian từng tầng dữ liệu</div>
                <ul style="font-size:0.85rem;color:#CBD5E1;margin-bottom:0;">
                    <li><strong>Dữ liệu lịch sử ngày (<code>1d</code>):</strong> <strong>{HISTORY_START_DATE} – {HISTORY_END_DATE}</strong> (~4 năm giao dịch HOSE).</li>
                    <li><strong>Dữ liệu nội phiên <code>5m</code>:</strong> 60 ngày gần nhất (giới hạn kỹ thuật của Yahoo Finance).</li>
                    <li><strong>Dữ liệu nội phiên <code>1m</code>:</strong> 7 ngày gần nhất (giới hạn kỹ thuật của Yahoo Finance).</li>
                    <li><strong>Dữ liệu Streaming Flink (<code>1s, 10s, 1m</code>) &amp; Tin tức kiểm chứng:</strong> Ghi nhận thực tế liên tục khi chạy hệ thống.</li>
                </ul>
            </div>
            """,
            unsafe_allow_html=True,
        )

    st.markdown("**Trạng thái thực tế của 5 bảng SQLite & file CSV trong máy bạn:**")
    st.dataframe(pd.DataFrame(get_warehouse_stats()), hide_index=True, width="stretch")

    c_dl1, c_dl2, c_dl3, c_dl4 = st.columns(4)
    if c_dl1.button("💾 Xuất lại toàn bộ 5 file CSV", width="stretch"):
        res = export_all_csvs()
        st.success(f"Đã xuất CSV: {res}")
    for col, label, path in [
        (c_dl2, "⬇️ Tải CSV Lịch sử 01/2023–12/2026", CSV_HISTORICAL),
        (c_dl3, "⬇️ Tải CSV Tin tức kiểm chứng", CSV_VERIFIED_NEWS),
        (c_dl4, "⬇️ Tải CSV Luồng Flink (1s/10s/1m)", CSV_FLINK_AGG),
    ]:
        if path.exists():
            col.download_button(
                label,
                data=path.read_bytes(),
                file_name=path.name,
                mime="text/csv",
                width="stretch",
            )
        else:
            col.button(label, disabled=True, width="stretch")

    with st.expander("Xem danh sách RSS Tier 1 trực tiếp & cấu trúc SQL DDL của 5 bảng"):
        st.dataframe(pd.DataFrame(OFFICIAL_RSS_FEEDS), hide_index=True, width="stretch")
        st.code(
            """-- 5 bảng chuẩn hóa trong data/vn_stock_warehouse.db (SQLite)
historical_prices(symbol, trade_date, open, high, low, close, volume, dividends, stock_splits,
                  daily_return_pct, ma20, ma50, vol_ma20, rsi14, bb_upper, bb_lower, source, fetched_at)
intraday_prices(symbol, interval_tf, bar_time, open, high, low, close, volume, source, fetched_at)
raw_stock_ticks(id, symbol, price, volume, source, market_bar_time, event_time, ingested_at)
flink_stream_agg(symbol, window_size, window_end, open_price, high_price, low_price, close_price,
                 volume_sum, change_pct, ticks, saved_at)
verified_news_sentiment(news_hash, symbol, title, summary, source_name, source_domain, verification_tier,
                        event_category, url, published_at, published_date_vn, model_name, sentiment,
                        prob_pos, prob_neu, prob_neg, sentiment_score, confidence, signal_label,
                        impact_channel, expected_order_flow, mapped_trade_date, price_t_minus_1,
                        price_t0_open, price_t0_close, ret_t0_pct, ret_t1_pct, ret_t3_pct,
                        vol_ratio_t0, impact_match, fetched_at)""",
            language="sql",
        )
