"""Phân loại sự kiện tài chính, cơ chế truyền dẫn Tin tức -> Lệnh -> Giá và đối chiếu thực nghiệm."""
import re
from datetime import datetime, time as dt_time, timedelta, timezone
from email.utils import parsedate_to_datetime
from typing import Dict, Optional, Tuple
from zoneinfo import ZoneInfo

import pandas as pd

VN_TZ = ZoneInfo("Asia/Ho_Chi_Minh")

EVENT_RULES = [
    (
        "KQKD & Lợi nhuận",
        [
            "lợi nhuận", "doanh thu", "lãi ròng", "báo lãi", "báo lỗ", "lỗ ròng", "biên lợi nhuận",
            "kết quả kinh doanh", "kqkd", "eps", "tăng trưởng lợi nhuận", "vượt kế hoạch", "doanh số",
            "profit", "revenue", "earnings", "net income", "quarterly results", "guidance", "loss",
        ],
        "Định giá cơ bản (EPS, P/E, dòng tiền kỳ vọng) thay đổi trực tiếp",
    ),
    (
        "Cổ tức & Phát hành",
        [
            "cổ tức", "chia thưởng", "phát hành", "esop", "chào bán", "mua lại cổ phiếu", "cổ phiếu quỹ",
            "tăng vốn", "chốt quyền", "ngày giao dịch không hưởng quyền",
            "dividend", "share buyback", "rights issue", "stock split", "capital raise",
        ],
        "Thay đổi suất sinh lời cổ đông & áp lực pha loãng / cung cổ phiếu",
    ),
    (
        "M&A, Hợp đồng & Mở rộng",
        [
            "m&a", "thâu tóm", "mua lại", "sáp nhập", "liên doanh", "hợp đồng", "mở rộng", "nhà máy",
            "đầu tư", "dung quất", "cửa hàng", "chuyển đổi số", "ai factory", "đối tác", "nvidia",
            "acquisition", "merger", "contract", "expansion", "partnership", "plant", "investment",
        ],
        "Kỳ vọng biên doanh thu dài hạn & quy mô tài sản hoạt động",
    ),
    (
        "Giao dịch nội bộ & Dòng tiền tổ chức",
        [
            "khối ngoại", "bán ròng", "mua ròng", "tự doanh", "nội bộ", "cổ đông lớn", "đăng ký mua",
            "đăng ký bán", "etf", "quỹ ngoại", "dragon capital", "pyn elite", "cơ cấu danh mục",
            "foreign investor", "insider", "stake", "fund", "institutional", "net buy", "net sell",
        ],
        "Tác động trực tiếp lên cung–cầu khớp lệnh ngắn hạn (Order-Flow Imbalance)",
    ),
    (
        "Vĩ mô, Thuế quan & Chính sách",
        [
            "lãi suất", "ngân hàng nhà nước", "nhnn", "tỷ giá", "usd/vnd", "lạm phát", "gdp", "fed",
            "thuế quan", "chống bán phá giá", "tariff", "anti-dumping", "interest rate", "sbv",
            "inflation", "policy", "regulation", "macro", "nâng hạng", "ftse", "msci", "upgrade",
        ],
        "Chi phí vốn (WACC), lãi suất chiết khấu & khẩu vị rủi ro toàn thị trường",
    ),
    (
        "Pháp lý, Quản trị & Rủi ro",
        [
            "xử phạt", "vi phạm", "khởi kiện", "điều tra", "thanh tra", "nợ xấu", "từ nhiệm",
            "miễn nhiệm", "đại hội cổ đông", "đhcđ", "cảnh báo", "kiểm soát",
            "penalty", "lawsuit", "investigation", "fine", "resign", "default", "warning", "risk",
        ],
        "Phần bù rủi ro (Equity Risk Premium) & tâm lý phòng thủ của nhà đầu tư",
    ),
    (
        "Diễn biến giá & Khuyến nghị CTCK",
        [
            "khuyến nghị", "giá mục tiêu", "target price", "mục tiêu", "vượt đỉnh", "lập đỉnh",
            "giảm sàn", "tăng trần", "bứt phá", "tích lũy", "phiên giao dịch", "cổ phiếu",
            "target", "rating", "downgrade", "buy rating", "sell rating", "rally", "drop",
        ],
        "Tâm lý động lượng (Momentum) & hiệu ứng theo báo cáo phân tích",
    ),
]


def parse_published_to_vn(published_raw: str) -> Tuple[Optional[datetime], str]:
    """Chuyển đổi chuỗi ngày RSS (RFC2822 hoặc ISO) sang giờ Việt Nam (UTC+7)."""
    if not published_raw:
        return None, ""
    dt = None
    try:
        dt = parsedate_to_datetime(published_raw)
    except Exception:
        pass
    if dt is None:
        try:
            dt = datetime.fromisoformat(published_raw.replace("Z", "+00:00"))
        except Exception:
            return None, ""
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    dt_vn = dt.astimezone(VN_TZ)
    return dt_vn, dt_vn.strftime("%Y-%m-%d %H:%M")


def classify_event(title: str, summary: str = "") -> Tuple[str, str]:
    """Phân loại nhóm sự kiện tài chính & kênh truyền dẫn vào định giá/cung cầu."""
    text = f"{title} {summary}".lower()
    for category, keywords, channel in EVENT_RULES:
        for kw in keywords:
            if kw.startswith(r"\b"):
                if re.search(kw, text, flags=re.IGNORECASE):
                    return category, channel
            elif kw in text:
                return category, channel
    return "Thông tin doanh nghiệp chung", "Cập nhật kỳ vọng nhà đầu tư và dòng thông tin nền"


def describe_order_flow_hypothesis(
    sentiment_score: float,
    event_category: str,
    published_dt_vn: Optional[datetime],
) -> Tuple[str, str]:
    """Mô tả cơ chế tin tức tác động lên lệnh mua/bán trên sổ lệnh (Order Book)."""
    timing_note = ""
    if published_dt_vn is not None:
        t = published_dt_vn.time()
        weekday = published_dt_vn.weekday()
        if weekday >= 5 or t >= dt_time(14, 45) or t < dt_time(9, 0):
            timing_note = " Tin phát ngoài giờ khớp lệnh → phản ứng tập trung ở phiên ATO kế tiếp."
        elif dt_time(11, 30) <= t < dt_time(13, 0):
            timing_note = " Tin phát trong giờ nghỉ trưa → phản ứng ở đầu phiên chiều (13:00)."
        else:
            timing_note = " Tin phát trong giờ giao dịch → phản ứng trực tiếp lên sổ lệnh khớp liên tục."

    if sentiment_score > 0.35:
        label = "Bullish mạnh"
        flow = (
            f"Tin tích cực mạnh ({event_category}) → kỳ vọng giá trị nội tại tăng → "
            "gia tăng lệnh Mua chủ động (MP/LO khớp thẳng vào giá Ask) và rút bớt lệnh Bán chờ giá thấp, "
            "tạo mất cân bằng dòng lệnh dương (OFI > 0) đẩy giá tăng kèm thanh khoản đột biến." + timing_note
        )
    elif sentiment_score > 0.15:
        label = "Bullish nhẹ"
        flow = (
            f"Tin tích cực nhẹ ({event_category}) → hỗ trợ tâm lý nắm giữ và lực cầu đặt LO nâng dần vùng giá Bid, "
            "biên độ tăng vừa phải nếu khối lượng xác nhận (Vol/MA20 > 1.0x)." + timing_note
        )
    elif sentiment_score < -0.35:
        label = "Bearish mạnh"
        flow = (
            f"Tin tiêu cực mạnh ({event_category}) → áp lực giảm tỷ trọng/cắt lỗ kích hoạt lệnh Bán chủ động "
            "(bán thẳng vào giá Bid / lệnh MP) và nới rộng biên độ High–Low, tạo mất cân bằng dòng lệnh âm (OFI < 0) "
            "khiến giá giảm mạnh." + timing_note
        )
    elif sentiment_score < -0.15:
        label = "Bearish nhẹ"
        flow = (
            f"Tin tiêu cực nhẹ ({event_category}) → bên mua thận trọng hạ giá đặt chờ LO thấp hơn, "
            "lực bán chủ động tăng nhẹ tạo áp lực điều chỉnh nếu thiếu dòng tiền đỡ giá." + timing_note
        )
    else:
        label = "Neutral"
        flow = (
            f"Tin trung tính / thông tin nền ({event_category}) → không tạo cú sốc lớn lên kỳ vọng định giá; "
            "sổ lệnh duy trì cân bằng tương đối giữa lệnh Mua và Bán (giá dao động quanh MA ngắn hạn)." + timing_note
        )
    return label, flow


def map_news_to_price_impact(
    published_dt_vn: Optional[datetime],
    sentiment_score: float,
    symbol_hist_df: pd.DataFrame,
) -> Dict:
    """
    Ánh xạ tin tức vào phiên giao dịch thực tế không gây look-ahead bias:
    - Trước 14:45 ngày giao dịch d -> T0 = phiên mở cửa đầu tiên >= d.
    - Sau 14:45 ngày giao dịch d -> T0 = phiên mở cửa đầu tiên > d.
    Lợi suất Close-to-Close (bao gồm gap ATO nếu tin phát ngoài giờ):
      R_T0 = (Close[T0] - Close[T-1]) / Close[T-1] * 100
      R_T1 = (Close[T+1] - Close[T-1]) / Close[T-1] * 100
      R_T3 = (Close[T+3] - Close[T-1]) / Close[T-1] * 100
      Vol_Ratio = Vol[T0] / MA20(Vol)[T-1]
    """
    empty = {
        "mapped_trade_date": None,
        "price_t_minus_1": None,
        "price_t0_open": None,
        "price_t0_close": None,
        "ret_t0_pct": None,
        "ret_t1_pct": None,
        "ret_t3_pct": None,
        "vol_ratio_t0": None,
        "impact_match": "Chưa đủ dữ liệu giá",
    }
    if published_dt_vn is None or symbol_hist_df is None or symbol_hist_df.empty:
        return empty

    df = symbol_hist_df.sort_values("trade_date").reset_index(drop=True)
    pub_date = published_dt_vn.date()
    target_date_str = (
        (pub_date + timedelta(days=1)).strftime("%Y-%m-%d")
        if published_dt_vn.time() >= dt_time(14, 45)
        else pub_date.strftime("%Y-%m-%d")
    )

    candidates = df.index[df["trade_date"] >= target_date_str].tolist()
    if not candidates:
        return {**empty, "impact_match": "Chờ phiên kế tiếp (T0)"}

    idx = candidates[0]
    row_t0 = df.iloc[idx]
    mapped_date = str(row_t0["trade_date"])
    p_open = float(row_t0["open"])
    p_close = float(row_t0["close"])

    if idx >= 1:
        base_close = float(df.iloc[idx - 1]["close"])
        prev_vol_ma20 = df.iloc[idx - 1]["vol_ma20"]
    else:
        base_close = p_open
        prev_vol_ma20 = None

    ret_t0 = ((p_close - base_close) / base_close * 100.0) if base_close > 0 else None
    ret_t1 = (
        (float(df.iloc[idx + 1]["close"]) - base_close) / base_close * 100.0
        if idx + 1 < len(df) and base_close > 0
        else None
    )
    ret_t3 = (
        (float(df.iloc[idx + 3]["close"]) - base_close) / base_close * 100.0
        if idx + 3 < len(df) and base_close > 0
        else None
    )

    vol_ratio = (
        float(row_t0["volume"]) / float(prev_vol_ma20)
        if prev_vol_ma20 is not None and pd.notna(prev_vol_ma20) and float(prev_vol_ma20) > 0
        else None
    )

    if ret_t0 is None:
        match_status = "Chờ dữ liệu"
    elif sentiment_score > 0.15:
        if ret_t0 > 0.1:
            match_status = "Khớp chiều (Tăng)"
        elif ret_t0 < -0.1:
            match_status = "Ngược chiều (Tin tốt - Giá giảm)"
        else:
            match_status = "Biên độ hẹp (Đi ngang)"
    elif sentiment_score < -0.15:
        if ret_t0 < -0.1:
            match_status = "Khớp chiều (Giảm)"
        elif ret_t0 > 0.1:
            match_status = "Ngược chiều (Tin xấu - Giá tăng)"
        else:
            match_status = "Biên độ hẹp (Đi ngang)"
    else:
        match_status = "Khớp (Trung tính / Đi ngang)" if abs(ret_t0) <= 1.2 else "Biến động mạnh dù tin trung tính"

    return {
        "mapped_trade_date": mapped_date,
        "price_t_minus_1": round(base_close, 2),
        "price_t0_open": round(p_open, 2),
        "price_t0_close": round(p_close, 2),
        "ret_t0_pct": round(ret_t0, 3) if ret_t0 is not None else None,
        "ret_t1_pct": round(ret_t1, 3) if ret_t1 is not None else None,
        "ret_t3_pct": round(ret_t3, 3) if ret_t3 is not None else None,
        "vol_ratio_t0": round(vol_ratio, 2) if vol_ratio is not None else None,
        "impact_match": match_status,
    }
