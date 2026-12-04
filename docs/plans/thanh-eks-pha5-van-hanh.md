Trạng thái: DONE · Owner: Thành · Reviewer: tự review · Liên quan: BL-THANH-58, BL-THANH-59, BL-THANH-61

## Mục tiêu

Nghiệm thu vận hành và bàn giao demo WikiPulse Ohio cho enwiki và viwiki.

## Phạm vi / Không làm

Dùng kho ba tháng và Gap cũ hiện tại. SSE, Kafka và worker tự bù tiếp tục chạy. Để việc nạp dữ liệu lịch sử, backfill thủ công, HPA và recovery registry sang plan sau. Xin ý kiến trước khi sửa lỗi code, thay hạ tầng, đổi node hoặc ngắt dịch vụ công khai.

## Các bước

- [x] Kiểm dashboard năm trang cho cả hai wiki, HTTPS và WebSocket.
- [x] Lấy ba mẫu cách một phút. Ghi UTC, cửa sổ LIVE, ACK, checkpoint, Gap, T_x, tốc độ bù, Spark, lỗi nguồn và chi phí.
- [x] Kiểm restart, chống trùng, biên bù trong môi trường thử. Tái dùng bằng chứng bù thật ở Pha 4.
- [x] Phục hồi PostgreSQL vào database thử và so mốc, checkpoint và số đếm mẫu cả hai wiki. Kiểm tuyến gateway tới hai node theo cấu hình hiện có.
- [x] Cập nhật runbook, chạy lượt cuối qua HTTPS và bàn giao người dùng review.

## Quyết định

Giữ Pha 5 ở REVIEW khi chờ người dùng xác nhận. Sau xác nhận và khi đủ bằng chứng, đánh DONE plan con và Pha 5 của plan tổng.

## Nhật ký

- 2026-12-04 — Mở plan theo phạm vi người dùng duyệt; dùng log và kết quả Pha 4 để tránh kiểm lại không cần thiết.

- 2026-12-04 — Hoàn tất lượt kiểm demo, phục hồi PostgreSQL vào local và cập nhật runbook Ohio. Giữ kho ba tháng và Gap cũ.

- 2026-12-04 — Người dùng xác nhận đã review dashboard trên Ohio và đồng ý kết quả. Đóng plan con Pha 5.

## Kết quả

Lượt kiểm ngày 04/12/2026 trên Ohio, profile `default`, region `us-east-2`.

| Hạng mục | Kết quả |
|---|---|
| Dashboard | 12 tổ hợp trang và bộ lọc mỗi wiki chạy qua Streamlit AppTest với API đang phục vụ. Overview phút/ngày/tháng, Trending 5/15/30/60 phút và ngày/tháng, Suspicious Edits, Revision History, System Status đều tải được. Trending tháng đo một lần, viwiki 0,49 giây, enwiki 29,09 giây. |
| LIVE và continuity | Ba mẫu 09:06–09:08 UTC, cửa sổ LIVE mới nhất chậm 4,08–4,41 giây lúc đọc. ACK và checkpoint cả ba partition tiến ở hai wiki. API trả Full, Gap lịch sử và Data sau Gap. T_x giữ 30/11 13:00:24.695841 UTC, Gap cũ kết thúc 04/12 04:23:15.151267 UTC. Số khoảng ngắt đã bù tăng từ 44 lên 45 ở viwiki, từ 36 lên 45 ở enwiki. Mẫu DB không có issue và lượt lọc log worker không thấy lỗi nguồn hoặc exception. |
| Spark và chi phí | Spark dùng 2,27–2,29 GiB trên giới hạn 4 GiB, không OOM hay restart trong mẫu. AWS Free Tier báo 135,89 USD credit còn lại. Cost Explorer Ohio cho ngày 04/12 đang ước tính 0 USD, chưa đủ để tính chi phí theo ngày. |
| Restart và chống trùng | Bộ thử PostgreSQL shadow đạt 8 test, bao gồm hai kịch bản dừng giữa lúc gọi nguồn và nối lại mà T_x giữ nguyên. Chạy thêm kịch bản restart bằng đúng module viwiki đã deploy, 1 test đạt. Worker chỉ bù khoảng SSE đã ghi, chờ checkpoint và đếm revision trùng Kafka/RecentChanges một lần. Test committer Pha 3 dùng chữ ký khác với image shadow nên kết quả của test đó không dùng để chấm phiên demo. |
| Phục hồi PostgreSQL | `pg_dump` toàn bộ hai schema theo snapshot riêng từng wiki. `pg_restore` vào PostgreSQL 16 local tách mạng, đối chiếu state, Gap cũ và checkpoint trùng khớp. Với mẫu 15/11 12:00–13:00 UTC, viwiki có 174 và enwiki có 4.839 revision; cả hai khớp tổng đếm theo phút. Lượt thử không phục hồi owner và ACL. |
| Gateway và HTTPS | HAProxy hoạt động, cả hai node trả `ok` qua 32443. HTTPS và health công khai 200, WebSocket 101. HTTP cổng 80 trả 404 khi truy cập trang gốc. Kiểm trên hai node đang Ready, chưa diễn tập thay node. |

### Tái hiện

- Kiểm Ohio theo [runbook](../../deploy/eks/README.md#vận-hành-demo-ohio). Worktree thao tác lưu script và JSON trong `artifacts/eks-ohio/phase5/`. Chạy `python artifacts/eks-ohio/phase5/check-dashboard.py <wiki>` cho từng wiki và `python artifacts/eks-ohio/phase5/sample-ohio.py` để ghi ba mẫu. Bằng chứng coverage tại `coverage.json`.
- Chạy `python artifacts/eks-ohio/phase5/restore-ohio.py <wiki>` từng wiki. Bản dump và kết quả đối chiếu lưu riêng tại `<wiki>-p5.pgdump` và `<wiki>-restore.json`. Log kiểm restart tại `shadow-current-runtime.log` và `shadow-viwiki-image-restart.log`.
- Chạy `python artifacts/eks-ohio/phase5/check-gateway.py` và `python artifacts/eks-ohio/probe-public-https.py`. Bằng chứng tại `gateway.json` và `https-final.log`. Lấy chi phí bằng AWS `ce get-cost-and-usage` (lọc `REGION=us-east-2`) và số dư bằng `freetier get-account-plan-state`.

Người dùng xác nhận [dashboard Ohio](https://wikipulse.recruitai.io.vn/) đạt yêu cầu trong lượt review ngày 04/12/2026.
