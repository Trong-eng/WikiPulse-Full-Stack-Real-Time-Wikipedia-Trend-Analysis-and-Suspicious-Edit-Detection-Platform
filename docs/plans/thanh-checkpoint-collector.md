Trạng thái: DONE · Owner: Thành · Reviewer: Final-Checker · Liên quan: BL-THANH-28, BL-THANH-50, plan tổng final-checker-lich-su-revision

## Mục tiêu

Lưu cursor SSE sau ACK bền vững và ghi nhận thông tin gián đoạn.

## Phạm vi / Không làm

Không khẳng định cursor chứng minh coverage, không thay đổi collector LIVE trước kiểm thử an toàn.

## Các bước

- [x] Pha 1: contract cursor sau ACK và heartbeat; producer/consumer, subagent review PASS (Lagrange).
- [x] Pha 2: checkpoint nguyên tử, resume và xử lý nguồn từ chối cursor; subagent review PASS (Kepler).
- [x] Pha 3: kiểm thử crash/restart/ACK ngoài thứ tự và môi trường riêng; subagent review PASS (Sartre).
- [x] Pha 4: evidence, dashboard nếu có API thật, báo cáo và dừng; final review PASS (Sagan).

## Quyết định

- Không lưu cursor trước ACK Kafka; crash giữa ACK và commit có thể gửi lại, khoảng sau restart vẫn chưa xác minh. Không thêm dedup trong collector.
- Người yêu cầu xác nhận Thành/Linh đã duyệt BL-THANH-50 ngày 27/11/2026; contract đã cập nhật tại `docs/contracts.md` mục Kafka. Tùy chọn opt-in, không rollout collector LIVE; dùng SQLite chuẩn Python để có atomic commit, khóa writer tự giải phóng khi crash và nhật ký gián đoạn trong một file.
- Sau khi hai phía chốt, cập nhật contract tại `docs/contracts.md` trước code và README module cùng thay đổi; ưu tiên tùy chọn CLI để tránh thêm biến môi trường/config dùng chung. Không mở rộng sang coverage registry hoặc API/dashboard của plan con sau.

## Nhật ký

- 2026-11-27 — Khi tích hợp plan con 3, review Curie tái hiện race lấy timestamp trước khóa ghi giữa observation và reporter heartbeat; thêm interleaving test RED và chuyển save/heartbeat/observe lấy timestamp trong cùng RLock. Không đổi schema/contract hoặc rollout LIVE; evidence hồi quy ở [plan recovery](thanh-coverage-recovery.md).

- 2026-11-27 — Tạo plan theo lộ trình được duyệt; chưa bắt đầu.
- 2026-11-27 — Người yêu cầu xác nhận đã duyệt và yêu cầu tiếp tục; mở lại plan, cập nhật contract opt-in trước code, chuẩn bị TDD và review từng pha. Không thêm biến môi trường/dependency hoặc sửa Compose/API/dashboard.
- 2026-11-27 — Bắt đầu pha 1 theo yêu cầu tiếp tục: đọc nguồn chuẩn, ownership, collector/ACK/SSE/entrypoint và test hiện có. Xác nhận cursor chỉ ở RAM; contract Kafka quy định restart từ stream hiện tại, trái mục tiêu resume bền vững; mở BL-THANH-50 và dừng trước code theo AGENTS.md §1/§6. Chưa commit/PR.
- 2026-11-27 — Baseline 24 test collector/main/SSE passed. Lượt đầu lỗi quyền Temp/cache; lượt thứ hai thiếu thư mục cha basetemp; lượt cuối dùng thư mục mới dưới `artifacts/collector-checkpoint-tests` và tắt cache, exit 0; không sửa test để né lỗi.
- 2026-11-27 — Subagent Beauvoir review pha 1 độc lập, chỉ đọc: xác nhận gate contract; yêu cầu đặc tả lỗi lưu/heartbeat phải làm tiến trình dừng, single-writer và atomic durability, định danh nguồn/đích/run, ID rỗng kể cả frame chỉ có ID, cùng bằng chứng gián đoạn không bị ghi đè. Đây là các điểm cần hai phía chốt, chưa phải acceptance triển khai.

- 2026-11-27 — Pha 1: Lagrange review độc lập PASS sau xác nhận Thành/Linh; không còn blocker contract. Pha 2: triển khai SQLite chuẩn Python, opt-in CLI, ACK prefix/ID-only, heartbeat và observations; không thêm dependency/env hoặc rollout LIVE.
- 2026-11-27 — TDD: checkpoint mới ban đầu lỗi import, sau triển khai 12 passed; test tích hợp Collector ban đầu 10 failed/1 passed, sau sửa 47 passed (gồm baseline). Thêm crash trước/sau commit, timestamp hỏng và WAL: 3 failed/15 passed rồi 29 passed sau validation. Kepler phát hiện cursor header sai gây retry vô hạn; thêm test leading-space/Unicode và cleanup recorder/Kafka: 3 failed/11 passed rồi 32 passed sau sửa tối thiểu, không trim/bỏ cursor. Kepler re-review pha 2 PASS; kiểm chứng độc lập hai nhánh lỗi offline exit 0.
- 2026-11-27 — Pha 3: regression 182 passed/8 skipped/4 deselected; Ruff pass. Kafka cô lập đầu tiên 1 passed/1 failed do advertised localhost/IPv6; tạo lại riêng broker test với advertised IPv4, không sửa runtime LIVE hoặc né bằng mock: 2 passed trong 45.53s. Hai CLI subprocess bị hard-kill có chủ đích; SQLite integrity OK, cursor sau ACK được resume, heartbeat sau 30 giây tách ACK, restart observation đúng một. Đã xóa đúng broker/network test do lượt này tạo; không dọn volume/checkpoint LIVE.
- 2026-11-27 — README cập nhật flag, vận hành state riêng, mã lỗi, test và giới hạn; BL-THANH-50 đóng quyết định theo xác nhận người yêu cầu (chưa commit/PR). Dashboard/API health qua loopback IPv4 bỏ proxy đều HTTP 200; probe localhost bằng PowerShell trước đó timeout, không dùng probe lỗi làm kết luận service hỏng. LIVE collector/Spark vẫn dùng image trước, không rollout code checkpoint. Không có endpoint/view checkpoint để demo trên dashboard.

- 2026-11-27 — Sartre review pha 3 độc lập PASS, không Critical/Important; chạy riêng 32 test checkpoint + 24 baseline được 56 passed trong 1.50s, exit 0. Không chạy lại Kafka hoặc đụng LIVE. Chuyển REVIEW để chốt pha 4; process crash không phải kiểm thử mất điện, SSE giả không xác minh retention Wikimedia.

- 2026-11-27 — Sagan final review pha 4 PASS, không Critical/Important; đối chiếu code/tests với contract, README, BL-THANH-50 và evidence, chạy scoped diff-check sạch. Chốt DONE plan con 2, cập nhật checkbox parent, dừng trước plan con 3. Chưa commit/push, chưa rollout LIVE hoặc mở rộng API/dashboard.

## Kết quả

Hoàn tất plan con 2, cả bốn pha review PASS. Checkpoint SQLite opt-in giữ tiền tố ACK qua restart, heartbeat và observations; không thêm dependency. Chưa bật cho collector LIVE. API/dashboard chưa có endpoint/trường checkpoint; dashboard hiện có vẫn hoạt động nhưng không thể demo checkpoint trên đó. Không dùng counters/cursor làm bằng chứng resume được nguồn tôn trọng hoặc coverage. Dừng trước plan con 3.

Baseline tái hiện từ repo root (thư mục tạm mới cho mỗi lượt, không đụng dữ liệu LIVE):

```powershell
$baselineRoot = Join-Path (Get-Location).Path 'artifacts\collector-checkpoint-tests'
[System.IO.Directory]::CreateDirectory($baselineRoot) | Out-Null
$baselineTemp = Join-Path $baselineRoot ([guid]::NewGuid().ToString('N'))
.\.venv\Scripts\python.exe -m pytest ingestion/collector/tests/test_collector.py ingestion/collector/tests/test_main.py ingestion/collector/tests/test_sse.py -q -p no:cacheprovider --basetemp $baselineTemp
```

Output: `24 passed in 0.57s`, exit 0. Đây chỉ là baseline hành vi hiện tại; chưa kiểm chứng checkpoint qua crash/restart.

Evidence sau triển khai, chạy từ repo root với thư mục basetemp mới cho mỗi lệnh:

```powershell
$testTemp = Join-Path $baselineRoot ([guid]::NewGuid().ToString('N'))
.\.venv\Scripts\python.exe -m pytest ingestion/collector/tests/test_checkpoint.py ingestion/collector/tests/test_checkpoint_collector.py -q -p no:cacheprovider --basetemp $testTemp
$testTemp = Join-Path $baselineRoot ([guid]::NewGuid().ToString('N'))
.\.venv\Scripts\python.exe -m pytest ingestion/collector/tests ingestion/tests replay/tests -q -m 'not integration' --ignore=ingestion/collector/tests/test_recording_spark.py -p no:cacheprovider --basetemp $testTemp
$env:WIKIPULSE_TEST_KAFKA = '127.0.0.1:49092'
$testTemp = Join-Path $baselineRoot ([guid]::NewGuid().ToString('N'))
.\.venv\Scripts\python.exe -m pytest ingestion/collector/tests/test_kafka_integration.py -q -p no:cacheprovider --basetemp $testTemp
.\.venv\Scripts\python.exe -m ruff check ingestion/collector/app/checkpoint.py ingestion/collector/app/collector.py ingestion/collector/app/main.py ingestion/collector/app/sse.py ingestion/collector/tests/test_checkpoint.py ingestion/collector/tests/test_checkpoint_collector.py ingestion/collector/tests/test_kafka_integration.py
```

Output lần lượt: `32 passed in 1.25s`; `182 passed, 8 skipped, 4 deselected in 4.89s`;
`2 passed in 45.53s`; `All checks passed!` — đều exit 0. Kafka test dùng image
`apache/kafka:3.9.1`, network/container riêng, KRaft một node, topic UUID, data tmpfs và port
49092; broker đã dọn sau test, muốn chạy lại phải cấp broker riêng theo README. Tám bài skip
là verifier shell EC2 yêu cầu POSIX Bash trên host Windows, bốn bài integration bị deselect; file recording Spark
không chạy vì host chưa có PySpark. Không dùng kết quả này thay cho kiểm thử Spark/downstream,
retention Wikimedia thật, dedup hoặc coverage.
