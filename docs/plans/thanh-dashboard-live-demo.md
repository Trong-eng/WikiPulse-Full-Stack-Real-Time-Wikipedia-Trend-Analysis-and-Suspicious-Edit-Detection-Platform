Trạng thái: REVIEW · Owner: Thành · Reviewer: Final-Checker · Liên quan: plan tổng final-checker-lich-su-revision

## Mục tiêu

Demo dashboard LIVE dùng dữ liệu mới, độ trễ mục tiêu không quá 2 phút; giữ publication lịch sử và demo REPLAY riêng.

## Phạm vi / Không làm

Run Spark, checkpoint, keyspace và API demo cô lập; không thay đổi pipeline LIVE hiện hữu hoặc kết luận coverage lịch sử đã đầy đủ.

## Các bước

- [x] Pha 1: kiểm tra runtime, tạo cấu hình offset và môi trường LIVE riêng; review độc lập.
- [x] Pha 2: kết nối API/dashboard, trạng thái mới/chậm và cửa sổ đang tích lũy; review độc lập.
- [x] Pha 3: kiểm thử và quan sát độ trễ ít nhất 10 phút, kiểm tra các trang; review độc lập.
- [x] Pha 4: ghi kết quả, lệnh vận hành và bàn giao dashboard để người dùng review.

## Quyết định

- Mục tiêu tối đa 2 phút; timestamp là thời gian sự kiện, không thay bằng đồng hồ máy.
- Kafka run mới bắt đầu latest, không suy ra lịch sử trước mốc khởi chạy. Các cửa sổ dài cần đủ thời gian tích lũy.
- Nếu môi trường mới làm ảnh hưởng LIVE hoặc không đạt mục tiêu, giữ demo REPLAY và báo rõ.

## Nhật ký

- 2026-12-04 — Theo yêu cầu người dùng, dừng collector đang lặp restart do Kafka local đã dừng. Gỡ 7 container và network của stack Docker local `wikipulse-history-live`. Kiểm tra Docker xác nhận còn đủ các volume Kafka, Cassandra và trạng thái collector, không thay đổi container dự án khác.

- 2026-11-28 — Bắt đầu triển khai plan LIVE theo yêu cầu; phân công subagent kiểm tra runtime, giao diện và offset.
- 2026-11-28 — Review độc lập runtime/offset, UI và test; sửa lỗi lịch sử khi quay lại trang sau khi Streamlit dọn widget; giữ scope ưu tiên demo. API đầy đủ nạp lịch sử và phục vụ LIVE cùng dashboard 8506; đo 11 mẫu qua 603,7 giây. Chờ người dùng xem dashboard.

## Kết quả

Keyspace `wikipulse_live_demo`, Spark container `wikipulse-dashboard-live-spark`, volume `wikipulse-dashboard-live-lake`, proxy Cassandra `wikipulse-dashboard-live-cassandra-proxy`; pipeline gốc và demo REPLAY 8505 được giữ nguyên. Streamlit LIVE `127.0.0.1:8506`, API đầy đủ `127.0.0.1:18086`; API tạm `127.0.0.1:18087` dùng đo LIVE trong khi API đầy đủ nạp lịch sử. Mốc các query Spark bắt đầu khoảng 2026-11-28 14:36 UTC, từng query chốt Kafka latest riêng; không suy ra coverage từ mốc này.

Kiểm tra code: `pytest dashboard/tests/test_live_freshness.py dashboard/tests/test_overview_kpi.py dashboard/tests/test_trending_v2.py dashboard/tests/test_revision_history.py processing/spark/tests/test_driver_contracts.py -q -p no:cacheprovider --basetemp <TEMP-ngắn> --import-mode=importlib` → 86 passed. Review độc lập không thấy blocker; AppTest 5 trang × 2 wiki với API chính không exception, đã sửa lỗi chuyển trang lịch sử phát hiện trong lượt này. Khoảng tùy chọn lịch sử có thể trở về biên mặc định khi rời rồi quay lại trang. Evidence thời gian và số dòng không chứa payload định danh: `artifacts/acceptance-20261128/live-demo-observations.jsonl` (ignored local).

Quan sát 11 mẫu qua **603,7 giây**, từ 14:39:04 đến 14:49:07 UTC: cả hai wiki, activity và các cửa sổ Trending 5/15/30/60 đều có dữ liệu ở mỗi mẫu, không gặp lỗi. Chênh lệch giữa thời điểm lấy mẫu và window_end là **4,3–7,9 giây tại các thời điểm lấy mẫu**, không phải bảo đảm độ trễ tối đa liên tục. API chính 18086 xác nhận LIVE và cả hai publication 12 tháng; dashboard 8506 health 200. Pipeline LIVE gốc vẫn có activity cập nhật trong khi chạy song song. Các cửa sổ dài vẫn có thể chưa tích lũy đủ, coverage lịch sử vẫn `unverified`.

Các container demo được giữ lại: `docker start wikipulse-dashboard-live-cassandra-proxy wikipulse-dashboard-live-spark` tiếp tục checkpoint riêng; `docker stop wikipulse-dashboard-live-spark wikipulse-dashboard-live-cassandra-proxy` chỉ dừng demo. Không xóa volume, checkpoint hay keyspace. Cần đối chiếu tình trạng Kafka và checkpoint trước khi resume sau thời gian dài; `latest` chỉ áp dụng lần đầu khi checkpoint chưa có offset.

Để chạy lại API đầy đủ và dashboard trên Windows từ repo sau khi cổng 18086/8506 đã trống:

```powershell
$selection = @{}
foreach ($wiki in @('enwiki','viwiki')) {
    $receipt = Get-Content "artifacts/acceptance-20261128/$wiki-12month.json" -Raw | ConvertFrom-Json
    $selection[$wiki] = @{directory="E:/data/wikipulse/revision-batches/acceptance-20261128/$wiki/12month/$($receipt.version_id)"; version_id=$receipt.version_id; dataset_kind='observed'}
}
$env:HISTORY_PUBLICATIONS = $selection | ConvertTo-Json -Compress -Depth 4
$env:HISTORY_RECOVERY_DB = 'E:/data/wikipulse/recovery-registry/plan3-demo-20261127T161523Z.sqlite'
$env:CASSANDRA_HOST = '127.0.0.1'; $env:CASSANDRA_PORT = '19044'; $env:CASSANDRA_KEYSPACE = 'wikipulse_live_demo'
$env:PIPELINE_MODE = 'LIVE'; $env:RUN_ID = 'dashboard-live-demo'; $env:PIPELINE_VERSION = '0.2.0'
$env:DASHBOARD_API_URL = 'http://127.0.0.1:18086'
Start-Process -FilePath '.\.venv\Scripts\python.exe' -ArgumentList '-m','uvicorn','api.app.main:app','--host','127.0.0.1','--port','18086' -WindowStyle Hidden
Start-Process -FilePath '.\.venv\Scripts\python.exe' -ArgumentList '-m','streamlit','run','dashboard/app.py','--server.address','127.0.0.1','--server.port','8506','--server.headless','true' -WindowStyle Hidden
```

API đầy đủ cần vài phút kiểm tra 12 tháng trước khi sẵn sàng. Khởi động lại các process chỉ sau khi xác định đúng PID/cổng; không dừng collector, Kafka hoặc Spark gốc. Các lệnh trên dùng receipts và publications local, không phải quy trình clean-clone.
