Trạng thái: REVIEW · Owner: Thành · Reviewer: Final-Checker · Liên quan: plan tổng final-checker-lich-su-revision

## Mục tiêu

Overview và Trending chọn phút/ngày/tháng và hiển thị dữ liệu lịch sử quan sát cho hai wiki, giữ demo LIVE.

## Phạm vi / Không làm

Không khẳng định publication đầy đủ hoặc liền mạch tới LIVE. Không mở rộng Suspicious Edits và System Status.

## Các bước

- [x] Pha 1: Overview lịch sử và test; chờ người dùng review giao diện.
- [x] Pha 2: chỉ mục ngày/trang từ publication bất biến, kiểm chứng và review kỹ thuật độc lập.
- [x] Pha 3: API, Trending lịch sử, tra tên hiện tại, contract và review kỹ thuật độc lập; giao diện chờ người dùng review.
- [x] Pha 4: test hai wiki, khởi động demo, evidence và bàn giao.

## Quyết định

- Revision thiếu page_id loại khỏi xếp hạng và được đếm riêng; tên trang tra từ Wikipedia là tên hiện tại.
- Chỉ mục gắn version, nằm riêng; không sửa publication hay checkpoint LIVE.
- Chủ động thông báo dữ liệu unverified/gap, kỳ chưa trọn và phạm vi publication.

## Nhật ký

- 2026-11-28 — Theo yêu cầu người dùng, ẩn các dòng chú thích phạm vi, coverage, page ID và tên trang trên Trending ngày/tháng; giữ dữ liệu và bảng xếp hạng.
- 2026-11-28 — Theo yêu cầu người dùng, bỏ các dòng chú thích cụ thể tại Overview/Trending, đổi tên trang Revision History và khắc phục dashboard 8506 dùng nhầm API cũ gây 404.
- 2026-11-28 — Xác nhận API cũ 18086 trả 404 cho `/api/v1/history/pages`, API mới 18088 trả 200; khởi động lại riêng Streamlit 8506 với `DASHBOARD_API_URL=http://127.0.0.1:18088`. Health dashboard 200; truy vấn Top-10 tháng 10/2026 cho cả hai wiki thành công. Dashboard suite 186 passed và Ruff đạt. Giữ cảnh báo khi dữ liệu LIVE chậm hoặc publication có gap.
- 2026-11-28 — Bắt đầu triển khai; giao các subagent Overview, chỉ mục và Trending, thực hiện API và tích hợp.
- 2026-11-28 — Overview lịch sử, chỉ mục và API/UI Trending đã triển khai. Chỉ mục viwiki 12 tháng hoàn tất; enwiki đang tổng hợp. Dashboard mới 8508/API 18088 tách khỏi phiên LIVE 8506/18086. Review độc lập chỉ mục/API đã kiểm scope, producer/consumer; đóng SQLite sau đọc theo nhận xét review.
- 2026-11-28 — Chỉ mục enwiki hoàn tất; xác minh API thật 30 ngày/12 tháng, AppTest hai trang ngày/tháng cho hai wiki, toàn bộ dashboard/API tests và Ruff. Hai subagent triển khai Trending/index dừng vì giới hạn quota; sau đó subagent độc lập đã review UI/API client, 19 test liên quan đạt, không thấy blocker. Giao diện vẫn chờ người dùng xem.

## Kết quả

Kiểm tra cuối: `dashboard/tests` 185 passed; `api/tests ingestion/collector/tests/test_history_page_index.py -m 'not integration'` 166 passed, 14 deselected; Ruff các file đã sửa đạt. AppTest dùng API thật: Overview và Trending ngày/tháng với enwiki và viwiki đều có chart, không lỗi/exception. API 18088 `health=ok`, `pipeline_mode=LIVE`; dashboard `http://127.0.0.1:8508` health 200.

Việc xây viwiki: 1.254.398 revision eligible, trong đó 1.111.025 có page ID, 143.373 thiếu ID; truy vấn Top-20 12 tháng qua API chính 18088 mất khoảng 0,5 giây tại lần đo, coverage vẫn unverified. Tra Wikipedia bằng HTTP từ môi trường demo trả 403 ở cả hai wiki; UI fallback page ID kèm liên kết `curid`, không khẳng định đã tra được tên. Cần kiểm lại khi mạng/nguồn truy cập Wikipedia hoạt động.

Enwiki 12 tháng: 62.135.555 revision eligible, 57.365.615 có page ID, 4.769.940 thiếu ID. Top-20 30 ngày: 0,43 giây với 948.879 có ID trên tổng 5.718.819; 12 tháng: 21,45 giây tại lần đo. AppTest Trending 12 tháng 22,02 giây. Đây là phép đo đơn lẻ, không phải bảo đảm hiệu năng. Output tại `E:/data/wikipulse/revision-batches/dashboard-page-index/`, API đọc index theo version; demo LIVE cũ không bị restart. Khoảng 30 ngày enwiki chứa tỷ lệ lớn revision thiếu ID và bảng chỉ đại diện phần có ID.

Để tái khởi chạy demo mới, làm theo lệnh cấu hình publication và Cassandra tại [plan LIVE](thanh-dashboard-live-demo.md#kết-quả), bổ sung `HISTORY_PAGE_INDEXES` như bên dưới trước khi chạy API; thay cổng API/dashboard bằng 18088/8508 và `DASHBOARD_API_URL` tương ứng:

```powershell
$indexes = @{}
foreach ($wiki in @('enwiki', 'viwiki')) {
    $receipt = Get-Content "artifacts/acceptance-20261128/$wiki-12month.json" -Raw | ConvertFrom-Json
    $indexes[$wiki] = "E:/data/wikipulse/revision-batches/dashboard-page-index/$wiki-$($receipt.version_id).sqlite"
}
$env:HISTORY_PAGE_INDEXES = $indexes | ConvertTo-Json -Compress
```
