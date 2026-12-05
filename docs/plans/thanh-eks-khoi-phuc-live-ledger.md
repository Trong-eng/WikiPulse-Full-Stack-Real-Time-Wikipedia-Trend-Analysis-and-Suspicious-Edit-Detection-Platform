Trạng thái: DONE · Owner: Thành · Reviewer: tự review · Liên quan: BL-THANH-59, BL-THANH-61

## Mục tiêu

Khôi phục dữ liệu phút trên Ohio và giảm tốc độ tăng của ledger ACK.

## Phạm vi / Không làm

PVC collector, ghi ACK và dọn mốc đã an toàn. Gap do worker hiện hành xử lý từ T_x. Không chạy bù hay đối soát dữ liệu bị bỏ lỡ thủ công.

## Các bước

- [x] Mở rộng PVC hiện có lên 5 GiB. Xác nhận collector và dữ liệu phút của hai wiki phục hồi.
- [x] Ghi mốc ACK liên tiếp mỗi 5 giây và trước khi đóng phiên có thể xác nhận. Kiểm thử thứ tự, lỗi và restart; triển khai riêng collector.
- [x] Dọn theo lô sau giới hạn an toàn của cả hai wiki. Giữ mốc phiên và ACK đã ghim. Sao lưu một lần trước khi bật dọn trên Ohio.
- [x] Ghi kết quả API, dashboard, tốc độ ghi và trạng thái worker bù. Đồng bộ manifest và runbook.

## Quyết định

- Giữ schema ledger v3 để worker đang chạy đọc được. Các thay đổi vẫn dùng một tiến trình ghi SQLite.
- Dùng PostgreSQL chỉ đọc để biết mốc đã xử lý của cả hai wiki. Thiếu bằng chứng thì bỏ lượt dọn.
- Tiêu chí khôi phục LIVE dựa trên các cửa sổ phút mới; không chờ T_x bắt kịp.

## Nhật ký

- 2026-12-05 — PVC 1 GiB đầy, ACK cuối 02:13:46 UTC. Mở rộng cùng ổ lên 5 GiB và khởi động lại riêng collector để filesystem nhận dung lượng.
- 2026-12-05 — API Overview và Trending phút trên Ohio đã trả cửa sổ kết thúc 04:08 UTC cho hai wiki. HTTPS health tốt và T_x giữ nguyên 04/12 04:23:15.151267 UTC. Để worker hiện tại bù từ T_x.
- 2026-12-05 — Triển khai collector theo lô 5 giây trên Ohio sau 81 test. Image được tạo từ digest trước đó bằng crane vì Docker Desktop không khởi động được.
- 2026-12-05 — Backup SQLite v3 bằng snapshot WAL chỉ đọc, `quick_check` đạt và SHA-256 khớp sau khi tải. Bản nén 325.039.822 byte lưu local trong `artifacts/collector-ack-dec05/`, ngoài repo chính.
- 2026-12-05 — Kafka còn offset nhưng worker continuity không đọc thêm. Khởi động lại lần lượt viwiki và enwiki. Cả hai tiếp tục từ checkpoint cũ, có batch 500 record và checkpoint tiến. Giữ cơ chế bù tự động đang cấu hình, không chạy bù thủ công.
- 2026-12-05 — Smoke image dọn ACK xác nhận psycopg và hai PostgreSQL reader. Rollout collector `1e42fa260614…`, ghi nhận lượt dọn và kiểm tra lại API qua tuyến dashboard.

## Kết quả

- PVC 5 GiB, filesystem dùng 20%. Overview 30 phút trả 21 dòng enwiki và 17 dòng viwiki. Trending 5 phút trả 10 trang enwiki và 8 trang viwiki. Cả bốn truy vấn HTTP 200, cùng mốc mới nhất 04:28 UTC. Kiểm tra qua HTTPS bằng Edge headless xác nhận hai trang đều vẽ dữ liệu Phút cho cả hai wiki.
- Từ 04:12 đến 04:27 UTC, ledger ghi **171 mốc ACK** qua hai phiên, đạt ngưỡng 180 dòng định kỳ trong 15 phút. Mẫu tại `artifacts/collector-ack-dec05/15min-sample.json`.
- Sau khi bật dọn, collector đọc được mốc an toàn của cả hai wiki. Lượt đầu báo `scanned=0 removed=0` vì cutoff 04/12 04:23:15.151267 UTC còn trước ACK đầu tiên. Test local chứng minh xóa mốc đủ điều kiện, giữ mốc ghim và checkpoint chậm hơn. T_x của cả hai wiki giữ nguyên trong lượt nghiệm thu do Kafka còn backlog.
- Chạy các test collector, ledger, ACK và retention liên quan cho kết quả **84 passed**. Suite collector khi bỏ ca recording cần PySpark: **1.430 passed, 270 skipped, 1 xfailed**. Sau khi Docker local hoạt động, ca recording Spark đạt **1 passed** bằng `docker run --rm --mount "type=bind,source=$($PWD.Path),target=/workspace,readonly" -e PYTHONDONTWRITEBYTECODE=1 -e SPARK_LOCAL_IP=127.0.0.1 --entrypoint python wikipulse-spark:0.1.0 -m pytest ingestion/collector/tests/test_recording_spark.py -q -p no:cacheprovider --tb=short`.
