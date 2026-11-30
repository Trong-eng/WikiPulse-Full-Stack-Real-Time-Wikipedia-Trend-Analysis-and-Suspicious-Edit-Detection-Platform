Trạng thái: DONE · Owner: Thành · Reviewer: Final-Checker · Liên quan: BL-THANH-28, BL-THANH-51, plan tổng final-checker-lich-su-revision

## Mục tiêu

Quản lý nhiều khoảng coverage và job recovery bền vững, có retry và tiếp tục sau restart.

## Phạm vi / Không làm

Không mặc định completed là verified; không suy gap chỉ vì wiki không có hoạt động.
Registry/worker là control-plane nội bộ ingestion, SQLite và staging riêng; không đổi contract Kafka/Silver/API, không replay vào LIVE, không sửa checkpoint Spark hoặc dữ liệu đang chạy. Contract phục vụ lịch sử vẫn chờ producer/consumer ở plan tổng.

## Các bước

- [x] Pha 1: contract khoảng UTC, coverage, job và SQLite WAL đơn writer có khóa/lease; review.
- [x] Pha 2: tạo job từ heartbeat/checkpoint/offset và khoảng nghi vấn; review.
- [x] Pha 3: tái sử dụng Kafka/SSE/RecentChanges/snapshot theo loại gián đoạn, retry/retention; review.
- [x] Pha 4: kiểm thử restart, trùng/overlap, lỗi nguồn, cạnh tranh; review, báo cáo và dừng.

## Quyết định

- Job completed độc lập trạng thái coverage; thiếu evidence giữ unverified/gap.
- Khoảng nửa mở `[start,end)`, chuẩn hóa UTC độ chính xác microsecond; lưu riêng từng khoảng, không cộng/merge overlap thành coverage đầy đủ. Exact duplicate dùng lại job; ghi nhận thiếu đã biết không được hạ về unverified khi retry.
- SQLite v1, WAL + synchronous FULL, khóa OS giữ suốt vòng đời một writer; restart đưa running về queued, giữ progress Bridge và lịch retry. Mỗi lần worker chỉ xử lý một trang, CLI chạy hữu hạn, retry giới hạn và tôn trọng Retry-After; không có scheduler/service mới.
- Evidence chỉ gồm loại quan sát và mốc UTC, không cursor/payload. Đọc bản checkpoint đã dừng/copy nhất quán ở chế độ read-only; thiếu heartbeat không chứng minh nguồn không có dữ liệu. Offset recovery cần khoảng UTC do operator cung cấp; offset đơn lẻ không được diễn giải thành thời gian.
- Kafka/SSE resume tái sử dụng runtime hiện có (Spark/collector), ghi rõ hành động bàn giao, không tự chạy lại raw vào pipeline do watermark/ownership. Worker bù revision riêng qua Bridge RecentChanges khi trong ngưỡng an toàn 29 ngày; khoảng cũ chờ snapshot local. Snapshot dùng lại extractor, không tải dump mới. Trạng thái chờ bàn giao/chờ snapshot không được ghi completed.
- Không cung cấp API đánh verified ở plan này. Evidence nguồn/pagination/kết quả và thời điểm kiểm tra được lưu riêng khỏi coverage; hợp nhất và API/dashboard ở plan con 4/5.

## Nhật ký

- 2026-11-27 — Tạo plan theo lộ trình được duyệt; chưa bắt đầu.
- 2026-11-27 — Bắt đầu plan con 3 sau khi user duyệt; khảo sát checkpoint, Bridge/queue, gap, snapshot/reconcile hiện có. Giữ thay đổi đang có và LIVE nguyên trạng; thực hiện test trước, review độc lập từng pha, không commit/push.
- 2026-11-27 — Pha 1 RED module chưa có → GREEN 9 tests; review độc lập Turing PASS, tự chạy 10 ca nền/handoff. Pha 2 import checkpoint RED thiếu method → GREEN 13 tests; review Curie đang chạy. Lần test worker đầu gặp Windows SQLite MAX_PATH do basetemp dài, rút ngắn vào `artifacts/r3-<8 ký tự>` thì 18 passed; không sửa nguồn để né lỗi môi trường.
- 2026-11-27 — Review pha 2 Curie phát hiện race timestamp/heartbeat ở producer; test interleaving tái hiện RED rồi sửa save/heartbeat/observe lấy timestamp dưới RLock. Hồi quy checkpoint + recovery 56 passed; ghi bổ sung nhật ký plan con 2, không đổi contract/rollout.
- 2026-11-27 — Review pha 3 Herschel phát hiện dump cắt cụt né retry, staging complete bị bỏ qua khi vừa quá retention và Retry-After chưa chặn job/registry khác. Cả ba có test RED → GREEN; bắt EOFError, nhận lại staging complete trước retention và fsync cooldown chung dưới API lock. Review pha 4 Aristotle độc lập tái hiện lại EOFError; bổ sung CLI regression xác nhận stderr không traceback và job sau vẫn chạy. Không còn finding Important/Critical chưa xử lý trong các review; không yêu cầu reviewer lặp vòng chỉ để xác nhận lại test.
- 2026-11-27 — Demo thật bằng snapshot viwiki local hoàn tất 4.580 revision cho `[2026-09-01,2026-09-02)` UTC, job completed nhưng coverage unverified; khoảng 105 giây. Nguồn giữ nguyên size/mtime, không chạm queue API hoặc LIVE. Tạo BL-THANH-51 cho Trọng cập nhật architecture/data-flow theo ownership. Dừng trước plan con 4, chưa commit/push.

## Kết quả

Có một module registry/worker và suite riêng, tái sử dụng Bridge/extractor. Kafka/SSE vẫn là handoff waiting tới runtime hiện có; không tự gọi completed hoặc sửa checkpoint downstream. Coverage không tự verified; không có hợp nhất/serving/dashboard ở plan này.

Evidence tái hiện từ repo root (basetemp ngắn để tránh Windows MAX_PATH):

```powershell
$testTemp = Join-Path (Get-Location).Path ('artifacts\r3-' + [guid]::NewGuid().ToString('N').Substring(0,8))
.\.venv\Scripts\python.exe -m pytest ingestion/collector/tests ingestion/tests replay/tests -q -m 'not integration' --ignore=ingestion/collector/tests/test_recording_spark.py -p no:cacheprovider --basetemp $testTemp
.\.venv\Scripts\python.exe -m ruff check ingestion/collector/app/history_recovery.py ingestion/collector/app/checkpoint.py ingestion/collector/app/history_bridge.py ingestion/collector/tests/test_history_recovery.py
```

- Hồi quy cuối: **210 passed, 8 skipped, 4 deselected in 5.60s**; riêng recovery **28 passed in 2.58s**. Ruff và scoped `git diff --check` sạch. 8 skip là verifier shell cần POSIX; bỏ bài PySpark vì host venv không có PySpark; không chạy Kafka integration vì plan này không đổi producer delivery.
- Crash test dùng subprocess `os._exit(91)` sau commit nguồn/trước finish registry; mở lại không refetch, không nâng coverage. Có test writer cạnh tranh, overlap/duplicate, Retry-After qua registry khác, nguồn lỗi/cắt cụt và retry budget bền qua restart.
- Demo tại `E:\data\wikipulse\recovery-registry\plan3-demo-20261127T161523Z.sqlite`, lệnh `python -m ingestion.collector.app.history_recovery --db <registry> status` trả job 1 viwiki, route snapshot, snapshot_id 2026-10, rows 4580, status completed, coverage unverified. Dump nguồn `E:\data\wikipulse\2026-10.viwiki.2026.tsv.bz2`; lệnh add/snapshot/run theo collector README, dùng khoảng UTC ở nhật ký, không chạy lại trên registry đã completed.
- Health dashboard/API HTTP 200. Collector/Spark giữ nguyên image và StartedAt so với trước plan 3; restart count 0, Kafka/Cassandra/Spark healthy. Dữ liệu registry **chưa xuất hiện trên dashboard**; thực hiện ở plan con 5 sau hợp nhất và review contract.
