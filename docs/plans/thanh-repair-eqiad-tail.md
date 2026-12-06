Trạng thái: DONE · Owner: Thành · Reviewer: tự review · Liên quan: BL-THANH-75, BL-THANH-72

## Mục tiêu

Cho repair đối soát bằng RecentChanges khi Kafka thiếu đúng mốc phía sau của eqiad. Ohio phải tự vượt đoạn trước ngắt và Gap SSE kế tiếp ở cả enwiki và viwiki.

## Phạm vi

Worker repair và PostgreSQL policy 2. Giữ biên gốc SSE và cơ chế xử lý Kafka hiện hành.

## Các bước

- [x] Thêm ngoại lệ, lưu riêng tiến độ đối soát và commit cùng bằng chứng.
- [x] Kiểm thử local, gồm biên lẻ giây, restart, Kafka backlog và lỗi khi ghi.
- [x] Triển khai viwiki rồi enwiki. Xác nhận T_x và dữ liệu API trên Ohio.

## Quyết định

Ngày 04/12/2026 UTC, T_x ở 10:18:39.205755, SSE báo ngắt 10:18:40.225528 và kết nối lại 10:18:41.511478. Đối soát hai khoảng riêng theo các mốc này.

## Nhật ký

- 2026-12-06 — Đọc PostgreSQL chỉ đọc. Cả hai schema đã có đúng một ACK tại mốc kết nối lại. Hash ba file worker local trùng image repair Ohio.
- 2026-12-06 — Kiểm thử PostgreSQL cô lập đạt 167 ca, hai ca mạng opt-in bỏ qua. Ca backup/restore chạy riêng trên fixture được chỉ định và đạt. Thử mất ACK, backlog, lỗi nguồn sau một trang, khởi động lại, xung đột ghi và tiếp tục vào Gap đúng biên.
- 2026-12-06 — Ohio viwiki sao lưu và kiểm tra archive, migration hoàn tất. Repair commit đoạn trước ngắt lúc 11:45:02 UTC và Gap lúc 11:45:05 UTC. API trả HTTP 200, coverage full toàn khoảng và số revision quan sát khớp PostgreSQL. T_x mẫu sau đạt 10:19:00 UTC ngày 04/12.
- 2026-12-06 — Ohio enwiki sao lưu và kiểm tra archive, migration hoàn tất. Repair commit đoạn trước ngắt lúc 11:47:50 UTC và Gap lúc 11:47:52 UTC. T_x đạt 10:19:00 UTC ngày 04/12. Revision History trả HTTP 200, coverage full và đếm 2 revision, khớp PostgreSQL.

- 2026-12-06 — Chuyển phần sửa và các phụ thuộc repair đã triển khai về checkout chính để review. Giữ phần ghi theo lô và dọn ACK của collector đang có trên main. Chạy lại bộ kiểm thử PostgreSQL, Kafka, RecentChanges và collector ngay trên main, đạt 199 ca, 3 bỏ qua. Ba mô-đun sửa chính có SHA-256 trùng với nội dung đã đưa vào image Ohio.

## Kết quả

- Local đạt 168 ca kiểm thử, gồm ca backup/restore chạy riêng. Hai ca RecentChanges mạng opt-in được bỏ qua. Chạy các suite `test_history_pg_{frontier_repair,sse_tail,historical_ack,auto_gap,retained_gap,shadow_advance,kafka,source}.py` và `test_history_live_observations.py` trong `ingestion/collector/tests`, với `WIKIPULSE_TEST_PG_DSN` trỏ fixture PostgreSQL.
- Cả hai wiki tự commit đúng hai khoảng và vượt mốc kết nối lại `2026-12-04T10:18:41.511478Z`. Khi đọc lại, T_x của viwiki là 10:36:00 UTC, của enwiki là 10:19:00 UTC cùng ngày. Không có mẫu lùi mốc và checkpoint của từng partition đều tiến. Image repair là `sha256:f1d031f81697ba3d6dfc6264f59b7c989a1762b301fd88e3bc6bb5c8b1b8a1dc`, image Kafka giữ digest trước rollout.
- Trên Ohio, `kubectl -n wikipulse logs deploy/<wiki>-continuity-workers -c repair --timestamps` cho thấy `sse_recentchanges_tail_committed` rồi `gap_committed`. Bằng chứng PostgreSQL và API tại `artifacts/ohio-repair-eqiad-20261206/{viwiki,enwiki}-accepted.json`.
