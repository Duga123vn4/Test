# Novel Studio — Bộ Công Cụ Dịch & Quản Lý Light Novel AI

## Cài đặt & Sử dụng nhanh (3 bước trên Windows)

1. **Cài Python 3.10 trở lên** (nếu máy chưa có): tải tại https://www.python.org/downloads/ *(nhớ tích ô **Add python.exe to PATH**)*.
2. **Chạy `1_Cai_Dat_Lan_Dau.bat`** (double-click 1 lần duy nhất): tự tạo môi trường ảo `.venv` và cài đặt 5 thư viện cần thiết.
3. **Mở `Novel_Studio.bat`**:
   - Vào tab **Cài Đặt & Model** → nhập **Google Gemini Free API Key** hoặc **OpenAI-Compatible Gateway** (LLMGate / OpenRouter / DeepSeek / OpenAI...) → bấm **Lưu Cài Đặt AI**.
   - Vào tab **Kho Truyện** → bấm **+ Tạo Bộ Truyện Mới** → vào **Dịch & Kho Raw** để cào Syosetu/Kakuyomu hoặc thả file `.txt` vào thư mục `raw/` của bộ truyện rồi bắt đầu dịch.

## Các tính năng chính
- **Dịch AI Prefix Cache + Smart Filter:** Tối ưu chi phí token, tự động cập nhật Glossary, Ma trận Xưng hô 2 chiều (`pronouns.md`), tự ngắt sớm nếu AI dính repetition loop, và tự sao lưu bản cũ vào `translated/.backup/` khi dịch đè.
- **Bảng Thuật Ngữ & Cảnh báo `⚠ Sót từ Raw`:** Quản lý nhân vật/kỹ năng/phe phái bằng Markdown thuần, hỗ trợ Undo/Redo Snapshot, đổi phân loại tự chuyển file, kiểm tra lỗi Canon.
- **Tab Tóm Tắt Chương độc lập:** Tóm tắt từ bản dịch, Raw tiếng Nhật hoặc văn bản dán tay; tách biệt hoàn toàn khỏi Glossary; tùy chỉnh prompt trực tiếp trong popup **Prompt gốc**.
- **Web Đọc Truyện cục bộ:** Đóng gói 1-click và đọc offline ngay trên trình duyệt.

## Lưu ý bảo mật
- File cấu hình API Key được lưu cục bộ tại `tools/ai_config.json` (có mẫu tham khảo ở `tools/ai_config.example.json`). Không chia sẻ file `tools/ai_config.json` cho người khác.
