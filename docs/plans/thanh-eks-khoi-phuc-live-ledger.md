Trạng thái: ACTIVE · Owner: Thành · Reviewer: tự review · Liên quan: BL-THANH-59, BL-THANH-61

## Mục tiêu

Khôi phục dữ liệu phút trên Ohio và giảm tốc độ tăng của ledger ACK.

## Phạm vi / Không làm

PVC collector, ghi ACK và dọn mốc đã an toàn. Gap do worker hiện hành xử lý từ T_x. Không chạy bù hay đối soát dữ liệu bị bỏ lỡ thủ công.

## Các bước

- [x] Mở rộng PVC hiện có lên 5 GiB. Xác nhận collector và dữ liệu phút của hai wiki phục hồi.
- [ ] Ghi mốc ACK liên tiếp mỗi 5 giây và trước khi đóng phiên có thể xác nhận. Kiểm thử thứ tự, lỗi và restart; triển khai riêng collector.
- [ ] Dọn theo lô sau giới hạn an toàn của cả hai wiki. Giữ mốc phiên và ACK đã ghim. Sao lưu một lần trước khi bật dọn trên Ohio.
- [ ] Ghi kết quả API, dashboard, tốc độ ghi và trạng thái worker bù. Đồng bộ manifest và runbook.

## Quyết định

- Giữ schema ledger v3 để worker đang chạy đọc được. Các thay đổi vẫn dùng một tiến trình ghi SQLite.
- Dùng PostgreSQL chỉ đọc để biết mốc đã xử lý của cả hai wiki. Thiếu bằng chứng thì bỏ lượt dọn.
- Tiêu chí khôi phục LIVE dựa trên các cửa sổ phút mới; không chờ T_x bắt kịp.

## Nhật ký

- 2026-12-05 — PVC 1 GiB đầy, ACK cuối 02:13:46 UTC. Mở rộng cùng ổ lên 5 GiB và khởi động lại riêng collector để filesystem nhận dung lượng.
- 2026-12-05 — API Overview và Trending phút trên Ohio đã trả cửa sổ kết thúc 04:08 UTC cho hai wiki. HTTPS health tốt và T_x giữ nguyên 04/12 04:23:15.151267 UTC. Để worker hiện tại bù từ T_x.

## Kết quả

- Collector đã Ready trên Ohio sau khi mở rộng PVC lên 5 GiB. Overview và Trending theo phút có dữ liệu mới cho cả hai wiki, kết thúc lúc 04:08 UTC.
