import io
import re
import requests
import numpy as np
import pandas as pd
import streamlit as st
from pypdf import PdfReader
from docx import Document
from sentence_transformers import SentenceTransformer

# =========================
# CẤU HÌNH ỨNG DỤNG
# =========================
st.set_page_config(
    page_title="Financial RAG Assistant",
    page_icon="📊",
    layout="wide"
)

OLLAMA_URL = "http://localhost:11434/api/chat"
DEFAULT_MODEL = "qwen2.5:3b"
EMBEDDING_MODEL = "sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2"

st.title("Trợ lý hỏi đáp tài liệu tài chính – Financial RAG")
st.write(
    "Tải báo cáo tài chính PDF, Word, TXT hoặc Excel (.xlsx), "
    "tạo chỉ mục và đặt câu hỏi dựa trên nội dung tài liệu."
)

# =========================
# TRÍCH XUẤT NỘI DUNG
# =========================
def extract_pdf(file):
    reader = PdfReader(io.BytesIO(file.getvalue()))
    pages = []
    for page_no, page in enumerate(reader.pages, start=1):
        text = page.extract_text() or ""
        if text.strip():
            pages.append({
                "text": f"[Trang PDF {page_no}]\n{text}",
                "source": file.name,
                "location": f"Trang {page_no}"
            })
    return pages


def extract_docx(file):
    doc = Document(io.BytesIO(file.getvalue()))
    parts = []

    for paragraph in doc.paragraphs:
        value = paragraph.text.strip()
        if value:
            parts.append(value)

    # Trích xuất cả nội dung bảng trong Word
    for table_no, table in enumerate(doc.tables, start=1):
        parts.append(f"[Bảng Word {table_no}]")
        for row in table.rows:
            cells = [cell.text.strip().replace("\n", " ") for cell in row.cells]
            if any(cells):
                parts.append(" | ".join(cells))

    text = "\n".join(parts)
    return [{
        "text": text,
        "source": file.name,
        "location": "Tài liệu Word"
    }] if text.strip() else []


def extract_txt(file):
    raw = file.getvalue()
    try:
        text = raw.decode("utf-8-sig")
    except UnicodeDecodeError:
        text = raw.decode("cp1258", errors="replace")

    return [{
        "text": text,
        "source": file.name,
        "location": "Tài liệu TXT"
    }] if text.strip() else []


def extract_xlsx(file):
    """Đọc tất cả sheet trong XLSX, chuyển từng dòng thành văn bản có nhãn cột."""
    excel = pd.ExcelFile(io.BytesIO(file.getvalue()), engine="openpyxl")
    records = []

    for sheet_name in excel.sheet_names:
        # header=0: dòng đầu tiên được xem là tên cột
        df = pd.read_excel(
            excel,
            sheet_name=sheet_name,
            header=0,
            dtype=object,
            engine="openpyxl"
        )
        df = df.dropna(how="all")

        lines = [f"[Tệp Excel: {file.name} | Sheet: {sheet_name}]"]
        if df.empty:
            continue

        for row_index, row in df.iterrows():
            fields = []
            for col_name, value in row.items():
                if pd.isna(value):
                    continue
                value_str = str(value).strip()
                if value_str and value_str.lower() != "nan":
                    fields.append(f"{str(col_name).strip()}: {value_str}")

            if fields:
                # +2 do Excel đánh số từ 1 và hàng đầu là header
                excel_row = int(row_index) + 2
                lines.append(f"Dòng {excel_row}: " + "; ".join(fields))

        content = "\n".join(lines)
        if len(lines) > 1:
            records.append({
                "text": content,
                "source": file.name,
                "location": f"Sheet: {sheet_name}"
            })

    return records


def extract_uploaded_file(file):
    ext = file.name.rsplit(".", 1)[-1].lower()
    if ext == "pdf":
        return extract_pdf(file)
    if ext == "docx":
        return extract_docx(file)
    if ext == "txt":
        return extract_txt(file)
    if ext == "xlsx":
        return extract_xlsx(file)
    raise ValueError(f"Định dạng chưa được hỗ trợ: .{ext}")


# =========================
# CHIA ĐOẠN VĂN BẢN
# =========================
def chunk_text(text, chunk_size=1000, overlap=150):
    text = re.sub(r"[ \t]+", " ", text)
    text = re.sub(r"\n{3,}", "\n\n", text).strip()

    if not text:
        return []

    chunks = []
    start = 0
    while start < len(text):
        end = min(start + chunk_size, len(text))

        # Ưu tiên cắt ở ranh giới dòng hoặc khoảng trắng
        if end < len(text):
            candidate = text.rfind("\n", start + int(chunk_size * 0.6), end)
            if candidate == -1:
                candidate = text.rfind(" ", start + int(chunk_size * 0.6), end)
            if candidate > start:
                end = candidate

        piece = text[start:end].strip()
        if piece:
            chunks.append(piece)

        if end >= len(text):
            break
        start = max(end - overlap, start + 1)

    return chunks


def build_chunks(records, chunk_size, overlap):
    all_chunks = []
    for record in records:
        for part in chunk_text(record["text"], chunk_size, overlap):
            all_chunks.append({
                "text": part,
                "source": record["source"],
                "location": record["location"]
            })
    return all_chunks


# =========================
# EMBEDDING VÀ TRUY XUẤT
# =========================
@st.cache_resource(show_spinner="Đang tải mô hình embedding...")
def load_embedding_model():
    return SentenceTransformer(EMBEDDING_MODEL)


def create_index(chunks, model):
    texts = [item["text"] for item in chunks]
    vectors = model.encode(
        texts,
        convert_to_numpy=True,
        normalize_embeddings=True,
        show_progress_bar=False
    )
    return vectors


def retrieve(question, chunks, vectors, model, top_k=5):
    query_vector = model.encode(
        [question],
        convert_to_numpy=True,
        normalize_embeddings=True,
        show_progress_bar=False
    )[0]

    scores = np.dot(vectors, query_vector)
    top_indices = np.argsort(scores)[::-1][:min(top_k, len(chunks))]

    results = []
    for idx in top_indices:
        item = dict(chunks[int(idx)])
        item["score"] = float(scores[int(idx)])
        results.append(item)
    return results


# =========================
# SINH CÂU TRẢ LỜI BẰNG OLLAMA
# =========================
def generate_answer(question, contexts, model_name):
    context_text = "\n\n".join(
        [
            f"Nguồn: {item['source']} | Vị trí: {item['location']}\n"
            f"Nội dung:\n{item['text']}"
            for item in contexts
        ]
    )

    system_prompt = """
Bạn là trợ lý phân tích tài liệu tài chính.
Chỉ sử dụng thông tin trong phần NGỮ CẢNH được cung cấp để trả lời.
Không tự bịa số liệu, tên doanh nghiệp, kỳ kế toán hoặc đơn vị tính.
Nếu tài liệu không có thông tin cần thiết, hãy nói rõ:
"Tài liệu được cung cấp chưa có đủ thông tin để kết luận."
Khi trả lời số liệu, phải nêu rõ kỳ báo cáo và đơn vị nếu tài liệu có cung cấp.
Nếu thực hiện phép tính từ số liệu trong ngữ cảnh, hãy trình bày công thức và kết quả.
Phân biệt rõ dữ liệu có trong tài liệu với nhận xét/suy luận.
Trả lời bằng tiếng Việt, rõ ràng và có cấu trúc.
"""

    user_prompt = f"""
NGỮ CẢNH TÀI LIỆU:
{context_text}

CÂU HỎI:
{question}

Hãy trả lời dựa trên ngữ cảnh ở trên. Không sử dụng kiến thức bên ngoài để tự điền số liệu.
"""

    response = requests.post(
        OLLAMA_URL,
        json={
            "model": model_name,
            "messages": [
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_prompt}
            ],
            "stream": False,
            "options": {"temperature": 0.1}
        },
        timeout=180
    )
    response.raise_for_status()
    data = response.json()
    return data.get("message", {}).get("content", "Mô hình không trả về nội dung.")


# =========================
# GIAO DIỆN
# =========================
with st.sidebar:
    st.header("Cấu hình")
    ollama_model = st.text_input("Tên mô hình Ollama", value=DEFAULT_MODEL)
    top_k = st.slider("Số đoạn nguồn truy xuất (Top-K)", 1, 10, 5)
    chunk_size = st.slider("Kích thước đoạn văn bản", 400, 1800, 1000, 100)
    overlap = st.slider("Độ chồng lấn giữa các đoạn", 0, 300, 150, 25)

    st.caption("Ollama cần đang chạy trên máy tính. Mô hình mặc định: qwen2.5:3b.")

uploaded_files = st.file_uploader(
    "Tải tài liệu tài chính lên",
    type=["pdf", "docx", "txt", "xlsx"],
    accept_multiple_files=True,
    help="Hỗ trợ PDF, DOCX, TXT và Excel XLSX."
)

if "chunks" not in st.session_state:
    st.session_state.chunks = []
if "vectors" not in st.session_state:
    st.session_state.vectors = None
if "indexed_files" not in st.session_state:
    st.session_state.indexed_files = []

col1, col2 = st.columns([1, 2])
with col1:
    build_button = st.button(
        "Đọc tài liệu và tạo chỉ mục",
        type="primary",
        use_container_width=True,
        disabled=not uploaded_files
    )
with col2:
    st.caption("Sau khi tạo chỉ mục thành công, bạn có thể đặt câu hỏi ở bên dưới.")

if build_button:
    try:
        with st.spinner("Đang trích xuất nội dung tài liệu..."):
            records = []
            errors = []

            for uploaded_file in uploaded_files:
                try:
                    file_records = extract_uploaded_file(uploaded_file)
                    records.extend(file_records)
                except Exception as exc:
                    errors.append(f"{uploaded_file.name}: {exc}")

            if errors:
                for error in errors:
                    st.warning(error)

            if not records:
                st.error("Không trích xuất được nội dung. Hãy kiểm tra lại tệp tải lên.")
                st.stop()

            chunks = build_chunks(records, chunk_size, overlap)

        if not chunks:
            st.error("Không tạo được đoạn văn bản để lập chỉ mục.")
            st.stop()

        with st.spinner("Đang tạo embedding và lập chỉ mục..."):
            embedding_model = load_embedding_model()
            vectors = create_index(chunks, embedding_model)

        st.session_state.chunks = chunks
        st.session_state.vectors = vectors
        st.session_state.indexed_files = [f.name for f in uploaded_files]

        st.success(
            f"Đã xử lý {len(records)} phần tài liệu và tạo {len(chunks)} đoạn dữ liệu."
        )
        st.write("**Tệp đã lập chỉ mục:** " + ", ".join(st.session_state.indexed_files))

    except Exception as exc:
        st.error(f"Có lỗi khi tạo chỉ mục: {exc}")

st.divider()
st.subheader("Hỏi đáp tài liệu")

if st.session_state.vectors is not None and st.session_state.chunks:
    question = st.text_area(
        "Nhập câu hỏi về báo cáo tài chính",
        placeholder="Ví dụ: Doanh thu thuần năm 2024 là bao nhiêu?",
        height=90
    )

    if st.button("Gửi câu hỏi", type="primary"):
        if not question.strip():
            st.warning("Bạn cần nhập câu hỏi.")
        else:
            try:
                with st.spinner("Đang tìm kiếm tài liệu và tạo câu trả lời..."):
                    embedding_model = load_embedding_model()
                    retrieved = retrieve(
                        question,
                        st.session_state.chunks,
                        st.session_state.vectors,
                        embedding_model,
                        top_k
                    )
                    answer = generate_answer(
                        question,
                        retrieved,
                        ollama_model.strip()
                    )

                st.markdown("### Câu trả lời")
                st.write(answer)

                st.markdown("### Các đoạn tài liệu được sử dụng")
                for i, item in enumerate(retrieved, start=1):
                    with st.expander(
                        f"{i}. {item['source']} – {item['location']} "
                        f"(độ tương đồng: {item['score']:.3f})"
                    ):
                        st.write(item["text"])

            except requests.exceptions.ConnectionError:
                st.error(
                    "Không kết nối được Ollama. Hãy mở Ollama và kiểm tra dịch vụ "
                    "tại http://localhost:11434."
                )
            except requests.exceptions.HTTPError as exc:
                st.error(
                    f"Ollama trả về lỗi: {exc}. Hãy kiểm tra tên mô hình bằng "
                    "`ollama list` và tải mô hình nếu cần."
                )
            except Exception as exc:
                st.error(f"Có lỗi khi trả lời: {exc}")
else:
    st.info("Hãy tải tài liệu và nhấn 'Đọc tài liệu và tạo chỉ mục' trước khi hỏi.")

st.caption(
    "Lưu ý: Kết quả do AI tạo ra cần được đối chiếu với báo cáo gốc. "
    "Ứng dụng hiện xử lý PDF có lớp văn bản; PDF scan cần OCR. "
    "Excel hỗ trợ XLSX; công thức cần có giá trị kết quả đã được lưu trong tệp."
)
