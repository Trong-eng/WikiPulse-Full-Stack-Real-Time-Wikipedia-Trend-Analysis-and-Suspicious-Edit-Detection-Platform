Trạng thái: DONE · Owner: Mạnh · Reviewer: tự review · Liên quan: BL-THANH-71, BL-THANH-67

## Mục tiêu

Thêm Giờ cho Overview và Trending. Khi theo dõi Revision History, hiển thị toàn bộ khoảng từ T_x đến mốc hiện tại của API và tối thiểu 60 phút nếu phạm vi dữ liệu cho phép.

## Phạm vi / Không làm

API continuity v2 và dashboard, kiểm thử local rồi triển khai lên EKS Ohio. Giữ các cửa sổ LIVE theo phút, chế độ chọn khoảng thủ công, publication và ảnh chụp đã đóng băng.

## Các bước

- [x] Mở nhóm theo phút/giờ trong API và client continuity v2, kiểm thử biên UTC và Gap.
- [x] Dùng chung bộ chọn UTC cho Overview và Trending, mặc định 24 giờ, tối đa 30 ngày.
- [x] Mở rộng hai biểu đồ Revision History và đánh dấu T_x cùng phản hồi.
- [x] Kiểm thử luồng cho hai wiki, tự review và cập nhật OpenAPI, contract, README.
- [x] Triển khai hai API continuity rồi cập nhật dashboard trên Ohio. Kiểm lại API, giao diện và HTTPS.

## Quyết định

- Trending theo Giờ xếp theo revision quan sát có page ID. Overview hiển thị cả các giờ chưa có số liệu.
- Revision History tự nhóm theo phút khi cửa sổ ≤2 giờ, theo giờ khi ≤14 ngày, theo ngày khi dài hơn.
- Revision History tự mở cửa sổ LIVE; chỉ hiện lựa chọn **Chọn khoảng thời gian** để nhập thủ công.

## Nhật ký

- 2026-12-04 — Chốt phạm vi và các biên thời gian để triển khai local.
- 2026-12-04 — Thêm nhóm phút/giờ cho API continuity v2, bộ chọn Giờ cho hai trang và cửa sổ tự động theo T_x.
- 2026-12-04 — Bỏ lựa chọn theo dõi 60 phút cố định theo yêu cầu. Kiểm thử chuyển wiki khi nguồn publication không có mục Giờ.
- 2026-12-04 — Mở lượt triển khai Ohio theo yêu cầu, xác định hai API continuity do dashboard gọi và image đang phục vụ để có thể khôi phục.
- 2026-12-04 — Đối chiếu mã trong pod, ghép các file đã nghiệm thu lên image hiện hành và cập nhật lần lượt viwiki, enwiki, dashboard. Bổ sung thiết kế và kết quả triển khai vào báo cáo kỹ thuật.

- 2026-12-04 — Chuyển phần dashboard và API đã triển khai về repo chính trên nhánh thanh/bl-thanh-59-eks-ohio. Bổ sung nội dung liên quan vào bản báo cáo đang chỉnh sửa tại đó.

- 2026-12-04 — Triển khai phần sửa biểu đồ Giờ và Revision History. Thêm năm khoảng 2–24 giờ, kiểm tra bằng Browser trước rollout Ohio.

- 2026-12-04 — Overview và Trending đọc Silver theo các khoảng 2/4/8/16/24 giờ. Revision History LIVE bỏ chọn khoảng, dùng trục UTC chung và hiển thị rõ vạch T_x trong ảnh.
- 2026-12-04 — Đưa API và dashboard mới lên Ohio sau khi hai wiki trả dữ liệu. Tác vụ Silver đầu tiên chạy 5 phút 16 giây trên cùng node với Spark, công bố 12 giờ quan sát cho mỗi wiki. CronJob đặt lịch phút 05 theo UTC.
- 2026-12-04 — Căn lại trục thời gian của cả hai biểu đồ Revision History. Trong ảnh local, khoảng trống giữa vùng vẽ và nhãn UTC là 8 pixel cho timeline và 16 pixel cho biểu đồ revision.

- 2026-12-04 — Bổ sung phần trăm Overview theo Giờ và mở rộng hai biểu đồ Revision History để phần Full trước T_x chiếm khoảng 20%, tối thiểu 60 phút khi đủ phạm vi. API trả kỳ trước từ cùng snapshot. Job đọc bổ sung counts một lần khi khởi tạo dữ liệu so sánh rồi giữ tối đa 48 giờ.
- 2026-12-04 — EKS Ohio đã chạy job `hourly-kpi-1204161046` và rollout API/dashboard. Đối chiếu API cho hai wiki và nghiệm thu giao diện HTTPS bằng Edge headless trong hồ sơ tạm.

## Kết quả

- Lượt bổ sung KPI và Full coverage: `python -m pytest api/tests -q -p no:cacheprovider` → 309 passed, 25 skipped. `python -m pytest dashboard/tests -q -p no:cacheprovider` → 313 passed. Hai ca Spark trong `processing/spark/tests/test_hourly_dashboard.py` đạt khi chạy trong container Spark.
- Ohio ghi 13 giờ Silver quan sát cho mỗi wiki tại 16:00 UTC ngày 04/12. API có đủ hai kỳ cho 2 và 4 giờ. Cửa sổ 8 giờ có 8/8 và 5/8 dòng, còn 16 và 24 giờ có 13 dòng kỳ đang chọn, 0 dòng kỳ trước. Dashboard ẩn phần trăm khi kỳ thiếu dữ liệu.
- `kubectl rollout status` hoàn tất cho API `7b1cc3aedfcb…` và dashboard `ce9b71c406e4…`. CronJob chạy theo lịch với Spark `3c5ba55fd30b…`. HTTPS health trả `ok`. Ảnh tại `artifacts/hourly-dashboard-review/`, tên bắt đầu bằng `hourly-kpi-`. Trình duyệt xác nhận bốn KPI 2 giờ có phần trăm và cả hai biểu đồ Revision History có vùng Full và vạch T_x cho hai wiki.

- Lượt sửa 2–24 giờ: API 308 passed, 25 skipped. Dashboard 308 passed, kiểm thử liên quan Revision History và Giờ đạt 47 test trước khi căn lại trục. Bộ kiểm thử Revision History đạt 35 test sau khi căn trục. Spark container đạt ca đối chiếu hai wiki qua nửa đêm, đếm biên tập viên và byte thay đổi.
- Dashboard Ohio hoạt động ở digest `f043c330b587…`, API ở digest `3d610fb59466…`. Health qua HTTPS trả `ok`. Bộ kiểm tra nội bộ ghi nhận cả hai endpoint Giờ trả HTTP 200 cho cả năm lựa chọn của hai wiki. Khoảng 16 và 24 giờ có 12 giờ Silver quan sát ở lần kiểm tra đầu.
- @Browser không khả dụng trong chat này. Kiểm tra hiển thị bằng trình duyệt headless cô lập, lưu ảnh trong `artifacts/hourly-dashboard-review/` của workspace chính. Sau rollout, chụp riêng từng wiki trên URL Ohio. Biểu đồ đều có dữ liệu và vạch T_x. Ảnh công khai có 8 pixel trống dưới dải Timeline và 16 pixel trống dưới các cột revision ở cả hai wiki.

- `python -m pytest -q -p no:cacheprovider api/tests` → 307 passed, 25 skipped.
- `python -m pytest -q -p no:cacheprovider dashboard/tests` → 308 passed. AppTest kiểm tra Giờ cho enwiki và viwiki, khoảng qua nửa đêm, khoảng giới hạn 30 ngày, Gap, hai biểu đồ Revision History, thay đổi T_x và khoảng thủ công.
- `git diff --check` trong phạm vi API, dashboard và contract không báo lỗi. Trên Windows, có thể truyền `--basetemp` với thư mục tạm ngắn mới cho mỗi lệnh pytest để tránh lỗi đường dẫn dài.
- Trên EKS Ohio (`default`, `us-east-2`), `kubectl -n wikipulse rollout status deployment/<tên>` báo hoàn tất cho `viwiki-continuity`, `enwiki-continuity` và `dashboard`. Kiểm tra lại cả ba đều Ready 1/1. Digest lần lượt là `858cbcfed91e…`, `0385e89019d2…` và `e799c9a21f63…`.
- API trả HTTP 200 cho nhóm phút/giờ và xếp hạng hai wiki qua tuyến dashboard thực tế. AppTest trên pod xác nhận Overview/Trending theo Giờ và hai biểu đồ Revision History dùng cùng trục UTC, cùng vạch T_x. HTTPS tạm timeout một lần khi chuyển dashboard. Kiểm tra lại trang gốc và `/_stcore/health` đều trả HTTP 200.
