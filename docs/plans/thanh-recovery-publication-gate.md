Trạng thái: DONE · Owner: Thành · Reviewer: Linh, Nhân · Liên quan: BL-THANH-55

## Mục tiêu

Chặn recovery export và publication cuối khi job chưa hoàn tất hoặc bridge chưa đọc hết phân trang; giữ `coverage=unverified`/`gap` như trạng thái độc lập.

## Phạm vi / Không làm

Không thay đổi nghĩa của `completed` thành bằng chứng coverage. Không thay đổi contract LIVE, LIVE collector, Kafka, Spark, hoặc quy tắc integrity của bundle tạm dùng để kiểm tra. Chỉ sửa history export/merge, test, và README của collector thuộc ownership Thành.

## Các bước

- [x] Pha 1 — Viết test RED cho trạng thái recovery chưa hoàn tất, sai identity/scope/counts, cursor và bridge chưa hết phân trang; một subagent reviewer riêng xác nhận test bám lỗi gốc.
- [x] Pha 2 — Sau review producer/consumer, thêm lệnh recovery-export chỉ đọc registry và staging; ghi liên kết recovery vào bundle/footer, cập nhật verifier nhưng vẫn cho phép verify integrity tạm; dùng subagent reviewer khác.
- [x] Pha 3 — Chặn final merge nếu bridge bundle không có liên kết recovery hợp lệ, pagination chưa hoàn tất, hoặc có nhiều export cho cùng job; giữ coverage độc lập; dùng subagent reviewer thứ ba.
- [x] Pha 4 — Kiểm thử chuỗi recovery → export → verify → merge → verify publication trong collector, cập nhật README và evidence tái hiện; reviewer độc lập đã kiểm tra. Tích hợp reader API v2 còn mở tại BL-THANH-56.

## Quyết định

- Registry được đọc ở chế độ chỉ đọc; không dùng constructor writer vì có thể đổi trạng thái job đang chạy.
- Bundle tạm vẫn có thể được integrity-verify khi pagination chưa hoàn tất; chỉ export recovery được phép tạo input final và final merge kiểm tra lại trạng thái job.
- Job hoàn tất, checksum, số dòng và pagination không nâng coverage.
- Recovery bundle ghi ID/route/counts của job, không lưu đường dẫn registry; `missing` là số sự kiện thiếu revision ID, tách khỏi số revision rows.
- Mỗi pha dùng reviewer subagent riêng, không dùng lại reviewer của pha trước.
- Reader API hiện chỉ nhận registry v1, trong khi worker tạo/nâng lên v2. Đây là lỗi tương thích producer/consumer, bàn giao Nhân ở [BL-THANH-56](../backlog.md); chưa sửa API hoặc thay contract khi chưa có review theo AGENTS.md.

## Nhật ký

- 2026-11-30 — Chạy lại API history + recovery export/merge: 154 passed, 2 failed do hai test merge cũ đưa page_id giả vào bridge v1 rồi kỳ vọng export giữ ID; contract/README hiện hành chủ ý xuất null vì receipt v1 không chứng thực page ID. Đổi hai fixture cần kiểm tra hợp nhất/conflict page ID sang snapshot, thêm test riêng chứng minh bridge v1 xuất page_id null; không thay code export hoặc contract. Chạy lại `.\.venv\Scripts\python.exe -m pytest api/tests/test_history.py ingestion/collector/tests/test_history_export_recovery.py ingestion/collector/tests/test_history_merge.py -q -p no:cacheprovider --basetemp C:/Users/Admin/AppData/Local/Temp/wp-recovery-1130b --import-mode=importlib` → 157 passed, 1 warning thư viện; Ruff scoped đạt. Không chứng minh registry của phiên demo đã cấu hình hay công nhận page ID bridge v1.

- 2026-11-28 — Theo yêu cầu ưu tiên demo và giữ giải pháp đơn giản, tiếp tục xử lý BL-THANH-56: bổ sung reader API tương thích registry do producer tạo, kiểm thử cô lập và review producer/consumer; không tác động registry hoặc pipeline LIVE.
- 2026-11-28 — Tạo plan sau review root-cause: export hiện nhận bridge chưa hoàn tất; merge cuối không đòi job recovery khớp.
- 2026-11-28 — Pha 1 hoàn tất test RED/GREEN cho job chưa hoàn tất, completed có `error_code`, scope hàng thực tế, route mismatch với staging hợp lệ, counts/missing và pagination/cursor; reviewer độc lập xác nhận các gate chính.
- 2026-11-28 — Pha 2/3 đã có code và tài liệu: registry read-only, recovery identity/provenance, bounds hiệu dụng, checksum staging, duplicate export, `--recovery-db` bắt buộc và coverage độc lập. Chưa có bằng chứng producer/consumer review riêng của Linh/Nhân để đóng contract gate.
- 2026-11-28 — Reviewer phát hiện WAL-only mutation trên bridge staging có thể qua merge dù main SQLite hash không đổi. Đã thêm gate từ chối active `-wal` và regression test; test mới pass, `test_history_merge.py` pass 44/44.
- 2026-11-28 — Pha 4 kiểm chứng mới: 4 regression gate tests pass, history suite pass 191 nhưng còn 1 failure cleanup/publication file trên Windows khi chạy toàn bộ `test_history_export_recovery.py`; test lỗi pass khi chạy riêng. Ruff và `git diff --check` pass.
- 2026-11-28 — Tiếp tục kiểm chứng: suite history chạy với thư mục tạm ngắn dưới TEMP và tắt cache đạt 192 passed; riêng recovery export đạt 44 passed. Đường dẫn tạm dài dưới repo tái hiện lỗi mở SQLite; không sửa code publication để che lỗi đường dẫn môi trường. Reviewer Pha 2 phát hiện staging/job có thể đổi trong lúc merge sau kiểm tra đầu vào; thêm hồi quy cho build, retry và publication cạnh tranh rồi kiểm tra lại recovery trước khi công bố hoặc trả kết quả.
- 2026-11-28 — Sáu trường hợp staging/job đổi trong lúc merge đều RED trước sửa và GREEN sau sửa; cả ba đường build, retry và publication cạnh tranh kiểm tra lại recovery sau verify. Herschel kiểm lại finding Pha 2 đã được xử lý; Popper review Pha 4 không thấy lỗi gate collector bổ sung nhưng phát hiện API chỉ đọc registry v1. History suite sau sửa đạt 198 passed trong 12,57 giây; Ruff sạch. Đã sửa README theo registry v2 và mở BL-THANH-56, giữ plan REVIEW chờ xử lý lỗi API và review của Linh/Nhân.

## Kết quả

**Đóng plan 2026-11-30:** Người dùng xác nhận mình và các thành viên đã review. Gate và reader v1/v2 được kiểm thử; lượt mới nhất API history + recovery export/merge đạt 157 bài, chi tiết trong Nhật ký. Registry publication chưa cấu hình cho demo local theo quyết định của người dùng; không coi kết quả này là nghiệm thu registry vận hành trên AWS hoặc xác nhận toàn bộ nguồn.

Gate collector đã triển khai và kiểm chứng; plan vẫn REVIEW vì còn lỗi tương thích API và review producer/consumer. Evidence cuối ngày 28/11/2026:

- Toàn bộ `ingestion/collector/tests/test_history_*.py`: **198 passed in 12.57s**, gồm 6 hồi quy staging/job đổi trong lúc merge (`6 passed, 44 deselected` khi chạy riêng). Các gate completed-with-error, hàng ngoài khoảng thời gian, route/counts, pagination và WAL cũng nằm trong suite này.
- Sáu hồi quy mới đều đã quan sát fail trước sửa, rồi pass sau sửa. Reviewer Herschel xác nhận sửa đúng finding; reviewer Popper xác nhận ba đường merge và không phát hiện thêm lỗi gate trong phạm vi collector. Đây là code review độc lập, chưa thay cho review của Linh/Nhân.
- Ruff cho export, merge, recovery, verifier và hai file test thay đổi: `All checks passed!`.
- Failure Windows trong evidence cũ phụ thuộc đường dẫn tạm dài; lần chạy cuối dùng TEMP ngắn đã qua toàn bộ suite. Không kết luận đã sửa một lỗi production từ kết quả này.

Lệnh chạy lại từ root repo:

```powershell
$historyTests = Get-ChildItem ingestion/collector/tests -Filter 'test_history_*.py' | ForEach-Object { $_.FullName }
$suiteTemp = Join-Path $env:TEMP ('wp-history-' + [guid]::NewGuid().ToString('N').Substring(0,8))
.\.venv\Scripts\python.exe -m pytest @historyTests -q -p no:cacheprovider --basetemp $suiteTemp
.\.venv\Scripts\python.exe -m ruff check ingestion/collector/app/history_export.py ingestion/collector/app/history_merge.py ingestion/collector/app/history_recovery.py ingestion/collector/app/history_verify_bundle.py ingestion/collector/tests/test_history_export_recovery.py ingestion/collector/tests/test_history_merge.py
git -c safe.directory=D:/DS-AI/WikiPulse-Full-Stack-Real-Time-Wikipedia-Trend-Analysis-and-Suspicious-Edit-Detection-Platform -c core.whitespace=cr-at-eol diff --check
```

**Lỗi reader còn mở — BL-THANH-56:** tạo registry cục bộ bằng `Registry` hiện tại, đóng writer, rồi cấu hình `HISTORY_RECOVERY_DB` trỏ tới file đó và gọi `HistoryStore.jobs()`. Probe đã trả `registry_version=2`, HTTP `503`, `code=DEPENDENCY_UNAVAILABLE`, `source=recovery_registry`. Producer dùng `REGISTRY_SCHEMA_VERSION=2`; consumer ở `api/app/history.py` vẫn yêu cầu `PRAGMA user_version == 1`, còn fixture API tự dựng v1 nên chưa bắt lỗi. Nhân cần review rồi bổ sung reader chỉ đọc tương thích v1/v2 và test dùng registry do producer tạo; giữ whitelist, giới hạn truy vấn và coverage độc lập. Chưa tác động registry hoặc dịch vụ LIVE.

Hai điều kiện đóng plan: (1) evidence review producer/consumer của Linh và Nhân cho contract recovery/publication; (2) xử lý và kiểm chứng reader API v2 ở BL-THANH-56. Coverage vẫn giữ `unverified`/`gap`; không nâng trạng thái vì job completed, checksum hoặc pagination.

**Cập nhật 2026-11-28:** Lỗi reader mô tả ở trên đã được sửa trong working tree: API đọc registry v1/v2 ở chế độ chỉ đọc, kiểm schema v2, giữ whitelist và không thay đổi job hoặc coverage. Test sử dụng registry thật do producer tạo, kể cả khi writer đang mở. Kiểm tra độc lập producer/consumer bằng subagent không phát hiện blocker; đây không phải xác nhận cá nhân của Linh hoặc Nhân. Một lượt review dùng đường dẫn TEMP dài có 15 test đạt và một test coverage trả 503; các lượt dưới dùng TEMP ngắn đều đạt, chưa kết luận nguyên nhân của lỗi đó.

- 2026-11-28 — Theo yêu cầu người dùng, khởi động lại riêng API của demo 12 tháng để nạp mã mới; giữ dashboard và pipeline LIVE.
- 2026-11-28 — API demo đã khởi động lại với mã mới trên cổng 18085; `/health` và dashboard `/_stcore/health` đều HTTP 200. `/api/v1/history/revisions?wiki=<enwiki|viwiki>&period=month` trả đúng version 12 tháng đã nghiệm thu, mỗi wiki 13 bucket và `coverage=unverified`. Dashboard: `http://127.0.0.1:8505`. Ghi chú phiên demo cũ bên dưới đã được thay thế bởi kết quả này.

- API không gồm integration: **162 passed, 14 deselected**; reviewer consumer chạy riêng history API: **50 passed**.
- Kiểm tra lại API history và dashboard history sau sửa: **97 passed**; bộ history collector: **198 passed**; Ruff đạt.
- Probe registry v2 khi writer đang mở: một job được đọc, trạng thái registry không đổi, coverage `unverified`.
- Dashboard demo hiện tại vẫn dùng tiến trình API đã khởi động trước bản sửa; không khởi động lại để tránh gián đoạn demo. Muốn dùng reader mới trong phiên đó phải khởi động lại API sau khi demo.
- Giữ plan REVIEW và trạng thái backlog theo ownership: vẫn cần review của Linh/Nhân và Nhân xác nhận item của mình; không coi subagent là chữ ký của họ.

```powershell
$tmpReview = Join-Path $env:TEMP ('wp-api-' + [guid]::NewGuid().ToString('N').Substring(0,8))
.\.venv\Scripts\python.exe -m pytest api/tests/test_history.py dashboard/tests/test_revision_history.py -q -p no:cacheprovider --basetemp $tmpReview --import-mode=importlib
```
