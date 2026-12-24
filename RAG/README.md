# Financial RAG Assistant (có hỗ trợ Excel XLSX)

## Chức năng
- Tải nhiều tài liệu PDF, DOCX, TXT, XLSX.
- Đọc tất cả sheet trong file XLSX và chuyển từng dòng thành văn bản có nhãn cột.
- Chia đoạn, tạo embedding đa ngôn ngữ, truy xuất Top-K theo cosine similarity.
- Dùng Ollama để sinh câu trả lời tiếng Việt và hiển thị các đoạn nguồn.

## Cài đặt trên Windows PowerShell
Nên dùng Python 3.11.

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
pip install -r requirements.txt
```

Cài Ollama từ https://ollama.com, sau đó:

```powershell
ollama pull qwen2.5:3b
```

Chạy ứng dụng:

```powershell
streamlit run app.py
```

Mở http://localhost:8501.

## Cách sử dụng
1. Tải báo cáo PDF/DOCX/TXT/XLSX lên.
2. Nhấn "Đọc tài liệu và tạo chỉ mục".
3. Nhập câu hỏi và nhấn "Gửi câu hỏi".
4. Mở các mục nguồn để kiểm tra nội dung được truy xuất.

## Giới hạn
- Excel hỗ trợ `.xlsx`, chưa hỗ trợ `.xls`.
- Tên cột được lấy từ hàng đầu tiên của mỗi sheet. Với bảng có tiêu đề nhiều tầng, cần chuẩn hóa trước.
- Công thức Excel không được thực thi; cần mở và lưu lại workbook trong Excel/LibreOffice để cập nhật giá trị tính toán được lưu.
- PDF scan cần OCR, chưa được tích hợp.
- Bảng phức tạp/ô gộp có thể cần xử lý thủ công.
- Câu trả lời AI phải được đối chiếu với tài liệu gốc.
- Embedding model cần tải ở lần chạy đầu tiên; Ollama cần chạy cục bộ.
