"""Thu thập tin tức kiểm chứng từ RSS chính thống & whitelist uy tín, phân tích FinBERT/PhoBERT và đối chiếu tác động giá."""
import argparse
import hashlib
import json
import os
import re
import time
from datetime import datetime, timezone
from urllib.parse import quote, urlparse

import feedparser
import requests
import torch
from bs4 import BeautifulSoup
from transformers import AutoModelForSequenceClassification, AutoTokenizer

from config import (
    CSV_VERIFIED_NEWS,
    MAX_NEWS_PER_SYMBOL,
    NEWS_REFRESH_SECONDS,
    OFFICIAL_RSS_FEEDS,
    SENTIMENT_FILE,
    SENTIMENT_MODE,
    STOCKS,
    TRUSTED_NEWS_DOMAINS,
)
from impact_analyzer import (
    classify_event,
    describe_order_flow_hypothesis,
    map_news_to_price_impact,
    parse_published_to_vn,
)
from storage import export_table_to_csv, init_db, load_historical_df, upsert_verified_news

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept": "application/rss+xml, application/xml, text/xml;q=0.9, */*;q=0.8",
}

MODEL_PROFILES = {
    "finbert": {
        "model_name": "ProsusAI/finbert",
        "rss_lang": "en",
        "rss_region": "VN",
        "rss_ceid": "VN:en",
        "query_key": "query_en",
        "label_alias": {
            "POSITIVE": "positive",
            "NEGATIVE": "negative",
            "NEUTRAL": "neutral",
        },
    },
    "phobert": {
        "model_name": "wonrax/phobert-base-vietnamese-sentiment",
        "rss_lang": "vi",
        "rss_region": "VN",
        "rss_ceid": "VN:vi",
        "query_key": "query_vi",
        "label_alias": {
            "POS": "positive",
            "NEG": "negative",
            "NEU": "neutral",
            "LABEL_0": "negative",
            "LABEL_1": "positive",
            "LABEL_2": "neutral",
        },
    },
}


def strip_html(raw: str) -> str:
    if not raw:
        return ""
    text = BeautifulSoup(raw, "html.parser").get_text(" ", strip=True)
    return re.sub(r"\s+", " ", text)[:400]


def normalize_domain(url_or_host: str) -> str:
    if not url_or_host:
        return ""
    raw = url_or_host.strip().lower()
    if not raw.startswith("http"):
        raw = "https://" + raw
    host = urlparse(raw).netloc.lower()
    if host.startswith("www."):
        host = host[4:]
    if host.startswith("m."):
        host = host[2:]
    return host


def is_trusted_domain(domain: str) -> bool:
    if not domain:
        return False
    return any(domain == td or domain.endswith("." + td) for td in TRUSTED_NEWS_DOMAINS)


def make_news_hash(symbol: str, url: str, title: str) -> str:
    norm_title = re.sub(r"[^a-z0-9\u00C0-\u1EF9]+", " ", title.lower()).strip()
    key = f"{symbol}|{norm_title}" if "news.google.com" in url else f"{symbol}|{url.strip().lower()}"
    return hashlib.sha256(key.encode("utf-8")).hexdigest()[:24]


def fetch_rss_feed(url: str):
    try:
        resp = requests.get(url, headers=HEADERS, timeout=12)
        if resp.status_code != 200:
            print(f"[RSS WARN] HTTP {resp.status_code} khi gọi {url}")
            return []
        parsed = feedparser.parse(resp.content)
        return parsed.entries or []
    except Exception as exc:
        print(f"[RSS ERROR] {url}: {exc}")
        return []


def matches_symbol(text: str, meta: dict) -> bool:
    for pattern in meta.get("keywords", []):
        if pattern.startswith(r"\b"):
            if re.search(pattern, text, flags=re.IGNORECASE):
                return True
        elif pattern.lower() in text.lower():
            return True
    return False


def load_model(mode: str):
    profile = MODEL_PROFILES[mode]
    model_name = profile["model_name"]
    print(f"Đang tải mô hình {model_name} (chế độ: {mode})...")
    tokenizer = AutoTokenizer.from_pretrained(model_name)
    model = AutoModelForSequenceClassification.from_pretrained(model_name)
    model.eval()
    return tokenizer, model, profile


def score_text(text: str, tokenizer, model, profile: dict):
    inputs = tokenizer(text, return_tensors="pt", truncation=True, max_length=192)
    with torch.no_grad():
        probs = torch.softmax(model(**inputs).logits, dim=1)[0].tolist()

    prob_map = {"positive": 0.0, "negative": 0.0, "neutral": 0.0}
    alias = profile["label_alias"]
    for idx, prob in enumerate(probs):
        raw_label = str(model.config.id2label.get(idx, f"LABEL_{idx}")).upper()
        norm_label = alias.get(raw_label, raw_label.lower())
        if norm_label in prob_map:
            prob_map[norm_label] = round(float(prob), 4)

    sentiment = max(prob_map, key=prob_map.get)
    confidence = round(max(prob_map.values()), 4)
    net_score = round(prob_map["positive"] - prob_map["negative"], 4)
    return sentiment, net_score, confidence, prob_map


def collect_tier1_entries() -> list:
    all_entries = []
    for feed_cfg in OFFICIAL_RSS_FEEDS:
        entries = fetch_rss_feed(feed_cfg["url"])
        print(f"[TIER 1] {feed_cfg['name']}: lấy được {len(entries)} mục")
        for entry in entries:
            title = (entry.get("title") or "").strip()
            link = (entry.get("link") or "").strip()
            if not title or not link:
                continue
            summary = strip_html(entry.get("summary") or entry.get("description") or "")
            published = (entry.get("published") or entry.get("updated") or "").strip()
            all_entries.append(
                {
                    "title": title,
                    "summary": summary,
                    "url": link,
                    "source_name": feed_cfg["name"],
                    "source_domain": feed_cfg["domain"],
                    "verification_tier": "Tier 1 - RSS chính thống trực tiếp",
                    "published_at": published,
                }
            )
    return all_entries


def collect_tier2_for_symbol(symbol: str, meta: dict, profile: dict) -> list:
    query = meta[profile["query_key"]]
    encoded = quote(query)
    url = (
        f"https://news.google.com/rss/search?q={encoded}"
        f"&hl={profile['rss_lang']}&gl={profile['rss_region']}&ceid={profile['rss_ceid']}"
    )
    entries = fetch_rss_feed(url)
    accepted = []
    for entry in entries:
        title = (entry.get("title") or "").strip()
        link = (entry.get("link") or "").strip()
        if not title or not link:
            continue

        source_obj = entry.get("source")
        src_title = ""
        src_href = ""
        if isinstance(source_obj, dict):
            src_title = (source_obj.get("title") or "").strip()
            src_href = (source_obj.get("href") or "").strip()

        domain = normalize_domain(src_href) or normalize_domain(link)
        if not is_trusted_domain(domain):
            lower_src = src_title.lower()
            if not any(k in lower_src for k in [
                "cafef", "vietstock", "vnexpress", "vneconomy", "báo đầu tư", "tin nhanh chứng khoán",
                "the investor", "vietnam news", "reuters", "bloomberg", "cnbc", "nikkei", "tuổi trẻ",
                "thanh niên", "dân trí", "nhân dân", "vietnamplus", "yahoo finance", "investing",
                "simply wall", "financial times", "wall street journal", "vir",
            ]):
                continue
            domain = domain or lower_src.replace(" ", "")

        summary = strip_html(entry.get("summary") or "")
        if src_title and title.endswith(f" - {src_title}"):
            title_clean = title[: -(len(src_title) + 3)].strip()
        else:
            title_clean = title

        published = (entry.get("published") or entry.get("updated") or "").strip()
        accepted.append(
            {
                "title": title_clean,
                "summary": summary,
                "url": link,
                "source_name": src_title or domain,
                "source_domain": domain,
                "verification_tier": "Tier 2 - Báo chí xác thực (Whitelist)",
                "published_at": published,
            }
        )
    return accepted


def run_once(tokenizer, model, profile: dict, mode: str):
    init_db()
    fetched_at = datetime.now(timezone.utc).isoformat()
    all_hist = load_historical_df()

    tier1_pool = collect_tier1_entries() if mode == "phobert" else []
    db_rows = []
    cache_payload = {
        "updated_at": fetched_at,
        "mode": mode,
        "model_name": profile["model_name"],
        "rss_lang": profile["rss_lang"],
        "symbols": {},
    }

    for symbol, meta in STOCKS.items():
        sym_hist = all_hist[all_hist["symbol"] == symbol].copy() if not all_hist.empty else None
        candidates = []

        if mode == "phobert":
            for item in tier1_pool:
                if matches_symbol(f"{item['title']} {item['summary']}", meta):
                    candidates.append(item)

        candidates.extend(collect_tier2_for_symbol(symbol, meta, profile))

        seen_hashes = set()
        seen_titles = set()
        verified_items = []

        for item in candidates:
            if len(verified_items) >= MAX_NEWS_PER_SYMBOL:
                break
            norm_title = re.sub(r"[^a-z0-9\u00C0-\u1EF9]+", " ", item["title"].lower()).strip()
            news_hash = make_news_hash(symbol, item["url"], item["title"])
            if news_hash in seen_hashes or norm_title in seen_titles:
                continue
            seen_hashes.add(news_hash)
            seen_titles.add(norm_title)

            sentiment, net_score, confidence, prob_map = score_text(
                item["title"], tokenizer, model, profile
            )
            pub_dt_vn, pub_vn_str = parse_published_to_vn(item["published_at"])
            event_category, impact_channel = classify_event(item["title"], item["summary"])
            signal_label, expected_flow = describe_order_flow_hypothesis(
                net_score, event_category, pub_dt_vn
            )
            impact = map_news_to_price_impact(pub_dt_vn, net_score, sym_hist)

            row = {
                "news_hash": news_hash,
                "symbol": symbol,
                "title": item["title"],
                "summary": item["summary"],
                "source_name": item["source_name"],
                "source_domain": item["source_domain"],
                "verification_tier": item["verification_tier"],
                "event_category": event_category,
                "url": item["url"],
                "published_at": item["published_at"],
                "published_date_vn": pub_vn_str,
                "model_name": profile["model_name"],
                "sentiment": sentiment,
                "prob_pos": prob_map["positive"],
                "prob_neu": prob_map["neutral"],
                "prob_neg": prob_map["negative"],
                "sentiment_score": net_score,
                "confidence": confidence,
                "signal_label": signal_label,
                "impact_channel": impact_channel,
                "expected_order_flow": expected_flow,
                **impact,
                "fetched_at": fetched_at,
            }
            db_rows.append(row)
            verified_items.append(row)

        avg_score = (
            round(sum(x["sentiment_score"] for x in verified_items) / len(verified_items), 4)
            if verified_items
            else 0.0
        )
        overall_signal = "Bullish" if avg_score > 0.15 else ("Bearish" if avg_score < -0.15 else "Neutral")
        cache_payload["symbols"][symbol] = {
            "name": meta["name"],
            "sector": meta["sector"],
            "avg_score": avg_score,
            "signal": overall_signal,
            "count": len(verified_items),
            "news": verified_items,
        }
        print(
            f"[{mode.upper()}] {symbol:<4} | {overall_signal:<7} | "
            f"avg_score={avg_score:+.4f} | verified_news={len(verified_items)}"
        )

    upsert_verified_news(db_rows)
    n_csv = export_table_to_csv("verified_news_sentiment", CSV_VERIFIED_NEWS, "published_at DESC, symbol ASC")

    tmp_path = SENTIMENT_FILE.with_suffix(".json.tmp")
    with open(tmp_path, "w", encoding="utf-8") as f:
        json.dump(cache_payload, f, ensure_ascii=False, indent=2)
    os.replace(tmp_path, SENTIMENT_FILE)
    print(f"[SAVED] SQLite + CSV ({n_csv} dòng tin kiểm chứng) + {SENTIMENT_FILE.name}")


def main():
    parser = argparse.ArgumentParser(description="Thu thập tin tức kiểm chứng & phân tích tác động giá")
    parser.add_argument(
        "--mode",
        choices=["finbert", "phobert"],
        default=SENTIMENT_MODE if SENTIMENT_MODE in MODEL_PROFILES else "finbert",
        help="finbert (ProsusAI/finbert, RSS tiếng Anh whitelist) hoặc phobert (RSS tiếng Việt chính thống)",
    )
    parser.add_argument("--once", action="store_true", help="Chạy 1 lần rồi thoát")
    args = parser.parse_args()

    tokenizer, model, profile = load_model(args.mode)
    if args.once:
        run_once(tokenizer, model, profile, args.mode)
        return

    try:
        while True:
            run_once(tokenizer, model, profile, args.mode)
            print(f"Nghỉ {NEWS_REFRESH_SECONDS}s trước lần cập nhật kế tiếp...\n")
            time.sleep(NEWS_REFRESH_SECONDS)
    except KeyboardInterrupt:
        print("\nĐã dừng news_sentiment.")


if __name__ == "__main__":
    main()
