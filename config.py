"""Cấu hình dùng chung cho pipeline phân tích cổ phiếu Việt Nam v2.0."""
import os
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent
DATA_DIR = BASE_DIR / "data"
CSV_DIR = DATA_DIR / "csv"
DB_PATH = Path(os.getenv("DB_PATH", str(DATA_DIR / "vn_stock_warehouse.db")))

CSV_DIR.mkdir(parents=True, exist_ok=True)

STOCKS = {
    "FPT": {
        "name": "CTCP FPT",
        "sector": "Công nghệ thông tin",
        "exchange": "HOSE",
        "yf_ticker": "FPT.VN",
        "query_vi": "cổ phiếu FPT",
        "query_en": "FPT Corporation Vietnam stock",
        "keywords": [r"\bFPT\b", "tập đoàn fpt", "ctcp fpt", "fpt software", "fpt telecom"],
    },
    "VCB": {
        "name": "Ngân hàng TMCP Ngoại thương Việt Nam (Vietcombank)",
        "sector": "Ngân hàng",
        "exchange": "HOSE",
        "yf_ticker": "VCB.VN",
        "query_vi": "cổ phiếu VCB Vietcombank",
        "query_en": "Vietcombank VCB Vietnam stock",
        "keywords": [r"\bVCB\b", "vietcombank", "ngoại thương việt nam"],
    },
    "HPG": {
        "name": "Tập đoàn Hòa Phát",
        "sector": "Thép & Vật liệu",
        "exchange": "HOSE",
        "yf_ticker": "HPG.VN",
        "query_vi": "cổ phiếu HPG Hòa Phát",
        "query_en": "Hoa Phat Group HPG Vietnam stock",
        "keywords": [r"\bHPG\b", "hòa phát", "hoa phat", "thép hòa phát"],
    },
    "VNM": {
        "name": "CTCP Sữa Việt Nam (Vinamilk)",
        "sector": "Hàng tiêu dùng",
        "exchange": "HOSE",
        "yf_ticker": "VNM.VN",
        "query_vi": "cổ phiếu VNM Vinamilk",
        "query_en": "Vinamilk VNM Vietnam stock",
        "keywords": [r"\bVNM\b", "vinamilk", "sữa việt nam"],
    },
    "MWG": {
        "name": "CTCP Đầu tư Thế Giới Di Động",
        "sector": "Bán lẻ",
        "exchange": "HOSE",
        "yf_ticker": "MWG.VN",
        "query_vi": "cổ phiếu MWG Thế Giới Di Động",
        "query_en": "Mobile World Investment MWG Vietnam stock",
        "keywords": [
            r"\bMWG\b",
            "thế giới di động",
            "the gioi di dong",
            "bách hóa xanh",
            "bach hoa xanh",
            "điện máy xanh",
            "mobile world",
        ],
    },
}

SYMBOLS = list(STOCKS.keys())

# Mốc thời gian thu thập dữ liệu lịch sử (Điều kiện tiên quyết #4)
HISTORY_START_DATE = os.getenv("HISTORY_START_DATE", "2023-01-01")
HISTORY_END_DATE = os.getenv("HISTORY_END_DATE", "2026-12-22")

# 3 mốc cửa sổ gần thời gian thực (Redpanda + Apache Flink)
STREAM_WINDOWS = ["1s", "10s", "1m"]

# Redpanda (tương thích giao thức Apache Kafka)
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:19092")
TOPIC_TICKS = os.getenv("TOPIC_TICKS", "stock-ticks")
TOPIC_AGG = os.getenv("TOPIC_AGG", "stock-agg")

# Chu kỳ lấy dữ liệu giá thật & phát tick
YF_POLL_SECONDS = float(os.getenv("YF_POLL_SECONDS", "5"))
EMIT_INTERVAL_SECONDS = float(os.getenv("EMIT_INTERVAL_SECONDS", "1"))

# File JAR kết nối Apache Flink <-> Kafka/Redpanda
FLINK_KAFKA_JAR_NAME = "flink-sql-connector-kafka-5.1.0-2.3.jar"
FLINK_KAFKA_JAR_PATH = Path(
    os.getenv("KAFKA_CONNECTOR_JAR", str(BASE_DIR / "jars" / FLINK_KAFKA_JAR_NAME))
)

# Nguồn RSS chính thống trực tiếp (Tier 1 - đã kiểm chứng hoạt động)
OFFICIAL_RSS_FEEDS = [
    {"name": "CafeF - Thị trường chứng khoán", "domain": "cafef.vn", "url": "https://cafef.vn/thi-truong-chung-khoan.rss", "lang": "vi"},
    {"name": "CafeF - Doanh nghiệp", "domain": "cafef.vn", "url": "https://cafef.vn/doanh-nghiep.rss", "lang": "vi"},
    {"name": "Vietstock - Cổ phiếu", "domain": "vietstock.vn", "url": "https://vietstock.vn/830/chung-khoan/co-phieu.rss", "lang": "vi"},
    {"name": "Vietstock - Hoạt động KD", "domain": "vietstock.vn", "url": "https://vietstock.vn/737/doanh-nghiep/hoat-dong-kinh-doanh.rss", "lang": "vi"},
    {"name": "VnExpress - Kinh doanh", "domain": "vnexpress.net", "url": "https://vnexpress.net/rss/kinh-doanh.rss", "lang": "vi"},
]

# Whitelist domain báo chí tài chính & cơ quan thông tấn uy tín (Tier 2 qua Google News RSS)
TRUSTED_NEWS_DOMAINS = {
    "cafef.vn",
    "vietstock.vn",
    "vnexpress.net",
    "vneconomy.vn",
    "baodautu.vn",
    "tinnhanhchungkhoan.vn",
    "ndh.vn",
    "theinvestor.vn",
    "vietnamnews.vn",
    "vir.com.vn",
    "vietnamplus.vn",
    "tuoitre.vn",
    "thanhnien.vn",
    "dantri.com.vn",
    "nhandan.vn",
    "thoibaotaichinhvietnam.vn",
    "nguoiduatin.vn",
    "reuters.com",
    "bloomberg.com",
    "cnbc.com",
    "ft.com",
    "finance.yahoo.com",
    "wsj.com",
    "nikkei.com",
    "asia.nikkei.com",
    "marketwatch.com",
    "investing.com",
    "simplywall.st",
    "seekingalpha.com",
    "fpt.com",
    "vietcombank.com.vn",
    "hoaphat.com.vn",
    "vinamilk.com.vn",
    "mwg.vn",
    "hsx.vn",
    "ssc.gov.vn",
}

CSV_HISTORICAL = CSV_DIR / "historical_ohlcv_2023_2026.csv"
CSV_INTRADAY = CSV_DIR / "intraday_prices_recent.csv"
CSV_RAW_TICKS = CSV_DIR / "raw_stock_ticks.csv"
CSV_FLINK_AGG = CSV_DIR / "flink_stream_agg.csv"
CSV_VERIFIED_NEWS = CSV_DIR / "verified_news_sentiment.csv"

SENTIMENT_MODE = os.getenv("SENTIMENT_MODE", "finbert").lower()
SENTIMENT_FILE = BASE_DIR / os.getenv("SENTIMENT_FILE", "sentiment_cache.json")
MAX_NEWS_PER_SYMBOL = int(os.getenv("MAX_NEWS_PER_SYMBOL", "15"))
NEWS_REFRESH_SECONDS = int(os.getenv("NEWS_REFRESH_SECONDS", "300"))
