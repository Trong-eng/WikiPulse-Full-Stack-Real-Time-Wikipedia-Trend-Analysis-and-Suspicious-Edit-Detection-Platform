Trạng thái: REVIEW · Owner: Thành · Reviewer: Final-Checker · Liên quan: BL-THANH-28, BL-THANH-58

## Mục tiêu

Kiểm kê snapshot Wikimedia, xác định phạm vi và mốc `T_x` ban đầu khả dụng cho từng wiki; chuẩn bị contract cho cơ chế cập nhật dữ liệu liên tục đã được người dùng lựa chọn.

## Phạm vi / Không làm

Chỉ đọc dữ liệu và metadata; không chỉnh sửa nguồn, collector, Spark, checkpoint, dashboard hoặc publication đang chạy. Contract mới là dự thảo, chưa thay đổi semantics API hiện tại. Dừng và báo cáo sau plan con này.

## Các bước

- [x] Pha 1: kiểm kê snapshot, bằng chứng nạp và mốc liên tục riêng cho enwiki/viwiki; review độc lập.
- [ ] Pha 2: dự thảo contract và review producer/consumer; subagent đã review kỹ thuật, chưa có xác nhận của các owner.
- [x] Cập nhật evidence và báo cáo người dùng; không triển khai worker ở plan con này.

## Quyết định

- Trạng thái Coverage Full mới là quy ước phạm vi nguồn trực tiếp theo lựa chọn người dùng, khác `verified` trong contract hiện hành; không áp dụng hồi tố tự động.
- Không suy điểm cuối snapshot từ thời điểm tải hay `T0` của publication gồm nhiều nguồn.
- Các hành vi LIVE hiện tại giữ nguyên; revision chỉ là tập con của các loại sự kiện.

## Nhật ký

- 2026-11-28 — Bắt đầu kế hoạch con 1; giao kiểm kê snapshot, đối chiếu evidence và review contract.
- 2026-11-28 — Ba subagent rà soát snapshot, audit và contract. Bản dự thảo được review 2 vòng, làm rõ thứ tự status, overlap, biên API và rollback/generation; xử lý thêm duplicate giống nhau/đồng hồ lùi. Đây là review kỹ thuật, không thay xác nhận producer/consumer. Hai phép đếm lại read-only dài đã chủ động dừng; không coi là kiểm thử hoàn tất. Kiểm tra HTTP RecentChanges enwiki/viwiki trả 200, không lưu payload.

## Kết quả

**Mốc bootstrap theo quy ước người dùng:** cả enwiki và viwiki có thể chọn `scope_start=2025-11-26T09:28:16Z`, `T_x=2026-11-01T00:00:00Z` cho snapshot `2026-10`; đây là mốc đề xuất, chưa được lưu vào state runtime. Wikimedia mô tả tên snapshot theo tháng cuối được bao gồm ([Wikitech](https://wikitech.wikimedia.org/wiki/Data_Platform/Data_Lake/Edits/MediaWiki_history_dumps#Versioning)). Full ở đây là quy ước nguồn/quy trình trong phạm vi revision đủ điều kiện, không phải chứng nhận đầy đủ tuyệt đối của upstream.

| Wiki | Snapshot trong phạm vi | Revision đủ điều kiện theo staging/audit cũ | `T_x` ứng viên |
|---|---|---:|---|
| enwiki | 12 partition tháng 2025-11…2026-10 | 57.351.587 | 2026-11-01 00:00 UTC |
| viwiki | 2 partition năm 2025/2026, cắt tới 01/11 | 1.110.558 | 2026-11-01 00:00 UTC |

- Manifest `E:/data/wikipulse/mediawiki-history/2026-10/manifest.json`: 13 file enwiki (gồm partition 11 partial) và 2 viwiki đều tồn tại và size khớp. Đối chiếu metadata source SHA của staging/bundle với manifest và audit cũ tại `artifacts/acceptance-20261128/{enwiki,viwiki}-audit.json` PASS. Audit trước ghi `bzip2 -t` 15 file thành công; lượt này không đọc/hash toàn bộ file lại. Hash nguồn do máy tự tính, không phải checksum upstream độc lập.
- Audit cũ so khớp dữ liệu source/staging/bundle/publication nhưng không phải extractor độc lập hay chứng nhận completeness. Enwiki 12 partition ở trên có tổng lấy từ metadata staging; viwiki 2026 có 999.797 revision trong toàn interval yêu cầu, trong đó 467 sau 01/11, cùng 111.228 revision năm 2025. Không thay đổi các file.
- Enwiki partition 2026-11: 16.131 event, trong đó 14.028 revision/create đến `2026-11-01T01:30:05Z`. Mốc cũ `2026-11-03T17:36:09Z` thuộc event `user/alterblocks`, không phải revision. Viwiki staging có 467 revision sau 01/11, max `2026-11-01T05:37:32Z`. Max sự kiện không chứng minh cutoff. `end_utc=2026-11-26T09:28:16Z` của staging sau cutoff chỉ là biên yêu cầu/danh nghĩa; publication tới mốc đó còn có bridge.
- Probe read-only HTTP RecentChanges hai wiki ngày 28/11: HTTP 200; không lưu payload. Lần này chưa chạy worker, chưa cập nhật `T_x`, chưa tạo Full runtime hoặc đếm lại toàn bộ staging.
- Dự thảo contract mới tại [contracts.md](../contracts.md#dự-thảo-continuity-revision--thành-linh-nhân-mạnh-chưa-áp-dụng), item quyết định [BL-THANH-58](../backlog.md#cần-nhóm-quyết-định). Review độc lập không còn blocker ở mức dự thảo; xác nhận producer/consumer vẫn cần hoàn tất trước khi code theo AGENTS.md. Bridge hiện có thể `complete=1` khi `missing>0`; không được coi complete là đủ để tiến `T_x`.
- RecentChanges thường giới hạn 30 ngày; worker hiện dùng ngưỡng an toàn **29 ngày** (`recovery_route`). Tính từ ứng viên 01/11, ngưỡng 29 ngày là **30/11/2026 00:00 UTC / 07:00 giờ Việt Nam**. Bridge cũ `[2026-11-01,2026-11-26T09:33:16Z)` đã được lưu với complete=1/missing=0; còn phải kiểm gate và cách tái sử dụng theo contract mới, không tự coi toàn bộ khoảng đó đã Full. Không nên giả định có thể gọi lại nguồn mãi.

Các lệnh kiểm tra đọc metadata và endpoint HTTP có thể tái tạo từ module `history_snapshot.py`, metadata SQLite dưới `E:/data/wikipulse/revision-batches/acceptance-20261128/<wiki>/staging` và audit JSON nêu trên; mở SQLite `mode=ro`, không in revision hoặc payload cá nhân. Không restart collector, Kafka, Spark hoặc dashboard.
