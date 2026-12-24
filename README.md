# VNQuant Stream Terminal (Bản nâng cấp v2.0)

## Hướng dẫn cập nhật (giữ nguyên `.venv/` và `jars/` cũ!)
1. Giải nén file `vn_stock_stream_demo_v2.zip`, copy đè các file `.py`, `.md`, `.vscode/`, `requirements.txt`, `setup.sh` vào thư mục `~/Downloads/vn_stock_stream_demo` cũ (**KHÔNG xóa `.venv/` và `jars/`**).
2. Trong Terminal VS Code tại thư mục `vn_stock_stream_demo`:
   ```bash
   source .venv/bin/activate
   python historical_crawler.py
   python news_sentiment.py --mode phobert --once
   ```
   *(Muốn dùng tin tiếng Anh + `ProsusAI/finbert` thì đổi `--mode phobert` thành `--mode finbert`.)*
3. Bật lại Redpanda:
   ```bash
   docker compose start
   ```
4. Chạy 4 Terminal song song (đều đã `source .venv/bin/activate`):
   - Terminal 1: `python producer.py`
   - Terminal 2: `python flink_job.py` *(mốc `1s`, `10s`, `1m`)*
   - Terminal 3: `python news_sentiment.py --mode phobert` *(hoặc `--mode finbert`)*
   - Terminal 4: `streamlit run app.py`
