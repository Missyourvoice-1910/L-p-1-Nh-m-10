# Mô tả 4 điều kiện tiên quyết & Cơ chế tác động Tin tức → Lệnh giá

## 1. Nguồn dữ liệu (Website, API, Dataset)
- **Giá cổ phiếu Việt Nam (sàn HOSE):** **Yahoo Finance** (`https://finance.yahoo.com`) truy xuất qua thư viện Python `yfinance` (5 mã: `FPT.VN`, `VCB.VN`, `HPG.VN`, `VNM.VN`, `MWG.VN`).
- **Tin tức đã kiểm chứng:**
  - **Tier 1 (RSS chính thống trực tiếp):**
    - CafeF — Thị trường chứng khoán: `https://cafef.vn/thi-truong-chung-khoan.rss`
    - CafeF — Doanh nghiệp: `https://cafef.vn/doanh-nghiep.rss`
    - Vietstock — Cổ phiếu: `https://vietstock.vn/830/chung-khoan/co-phieu.rss`
    - Vietstock — Hoạt động kinh doanh: `https://vietstock.vn/737/doanh-nghiep/hoat-dong-kinh-doanh.rss`
    - VnExpress — Kinh doanh: `https://vnexpress.net/rss/kinh-doanh.rss`
  - **Tier 2 (Google News RSS lọc whitelist domain uy tín):** Chỉ giữ tin từ báo chí tài chính & cơ quan thông tấn chính thống (`cafef.vn`, `vietstock.vn`, `vnexpress.net`, `vneconomy.vn`, `baodautu.vn`, `tinnhanhchungkhoan.vn`, `reuters.com`, `bloomberg.com`, `cnbc.com`, `nikkei.com`, `vietnamnews.vn`, `theinvestor.vn`...).
- **Mô hình NLP tài chính:** `ProsusAI/finbert` (tiếng Anh) và `wonrax/phobert-base-vietnamese-sentiment` (tiếng Việt).

## 2. Quy trình thu thập dữ liệu (Crawler, API Key, Tần suất cập nhật)
| Module | Vai trò | API Key | Tần suất cập nhật | Đầu ra |
| :--- | :--- | :--- | :--- | :--- |
| `historical_crawler.py` | Tải OHLCV ngày (`1d`) + nội phiên (`5m`, `1m`), tính sẵn MA20, MA50, Bollinger (20,2), RSI(14) | Không cần | Chạy 1 lần đầu & khi bấm nút cập nhật | SQLite + CSV `historical_ohlcv_2023_2026.csv`, `intraday_prices_recent.csv` |
| `producer.py` | Polling Yahoo Finance, đẩy JSON vào Redpanda (`stock-ticks`) | Không cần | Poll API **5s**, phát tick **1s**, ghi DB lô **10s** | Redpanda `stock-ticks` + SQLite/CSV `raw_stock_ticks` |
| `flink_job.py` | Apache Flink 2.3.1 gom cửa sổ `TUMBLE` 3 mốc **1s, 10s, 1m** | Không cần | Liên tục theo thời gian thực | Redpanda `stock-agg` |
| `news_sentiment.py` | Crawl RSS Tier 1 + Tier 2, khử trùng URL/tiêu đề, phân loại sự kiện, chấm NLP, ánh xạ T0/T+1/T+3 | Không cần | **300 giây (5 phút/lần)** | SQLite + `verified_news_sentiment.csv` + `sentiment_cache.json` |
| `app.py` | Dashboard Streamlit 4 tab, vẽ nến Nhật chứng khoán, luồng Flink & lưu `stock-agg` | Không cần | Làm mới **2–15 giây** | SQLite/CSV `flink_stream_agg` |

*(Ghi chú: Yahoo Finance và RSS công khai KHÔNG yêu cầu API key. Mở rộng sang nguồn tick thị trường có khóa như Alpaca API sẽ khai báo qua `.env`.)*

## 3. Lưu trữ dữ liệu (SQLite Database & CSV)
Lưu song song trong **SQLite (`data/vn_stock_warehouse.db`, chế độ WAL)** và **5 file CSV chuẩn UTF-8-BOM (`data/csv/`)**:
1. `historical_prices` / `historical_ohlcv_2023_2026.csv` — PK `(symbol, trade_date)`
2. `intraday_prices` / `intraday_prices_recent.csv` — PK `(symbol, interval_tf, bar_time)`
3. `raw_stock_ticks` / `raw_stock_ticks.csv` — PK `id`
4. `flink_stream_agg` / `flink_stream_agg.csv` — PK `(symbol, window_size, window_end)` (3 mốc `1s`, `10s`, `1m`)
5. `verified_news_sentiment` / `verified_news_sentiment.csv` — PK `news_hash`

## 4. Thời gian thu thập dữ liệu
- **Dữ liệu lịch sử ngày (`1d`):** **`01/01/2023 – 22/12/2026`** (~4 năm giao dịch, ~990 phiên/mã).
- **Dữ liệu nội phiên `5m`:** 60 ngày gần nhất (giới hạn kỹ thuật của Yahoo Finance).
- **Dữ liệu nội phiên `1m`:** 7 ngày gần nhất (giới hạn kỹ thuật của Yahoo Finance).
- **Dữ liệu streaming gần thời gian thực (`1s`, `10s`, `1m`) & Tin tức kiểm chứng:** Cập nhật liên tục khi chạy và tích lũy dần vào SQLite/CSV.

## 5. Cơ chế giải thích: Tin tức tác động lên lệnh giá cổ phiếu như thế nào?
1. **Thông tin → Kỳ vọng định giá:** KQKD, cổ tức, M&A, giao dịch khối ngoại/nội bộ, vĩ mô tác động trực tiếp lên EPS, chi phí vốn (WACC) hoặc phần bù rủi ro.
2. **Kỳ vọng → Mất cân bằng dòng lệnh (Order-Flow Imbalance — OFI):**
   - **Tin tích cực ($S > 0.15$):** Tăng **lệnh Mua chủ động** (khớp thẳng vào giá bán Ask / lệnh MP, nâng giá đặt LO) → $\text{OFI} > 0$ → đẩy giá khớp tăng.
   - **Tin tiêu cực ($S < -0.15$):** Tăng **lệnh Bán chủ động** (bán vào giá mua Bid / lệnh MP, cắt lỗ) → $\text{OFI} < 0$ → đẩy giá giảm kèm biên độ mở rộng.
3. **Ánh xạ phiên chống look-ahead bias:** Tin trước `14:45` (giờ VN) ánh xạ vào phiên `T0` cùng ngày; tin sau `14:45`/cuối tuần ánh xạ vào phiên mở cửa `ATO` kế tiếp.
4. **Kiểm chứng thực tế:** Tính lợi suất Close-to-Close ($R_{T0}, R_{T+1}, R_{T+3}$) và tỷ lệ thanh khoản đột biến ($\text{Vol}_{T0} / \text{MA20}(\text{Vol})_{T-1}$).
