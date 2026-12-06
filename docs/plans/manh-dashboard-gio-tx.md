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
- Revision History tự nhóm theo 5 phút đến hết 1 ngày, 15 phút khi trên 1 đến 6 ngày, 1 giờ khi trên 6 đến 14 ngày và 1 ngày khi dài hơn.
- Revision History tự mở cửa sổ LIVE; chỉ hiện lựa chọn **Chọn khoảng thời gian** để nhập thủ công.

## Nhật ký

- 2026-12-06 — Triển khai độ rộng cột Revision History theo khoảng xem lên Ohio trên nền repo chính. Giữ vùng Full trước T_x và bố cục hai biểu đồ, đưa bộ chọn kỳ vào đúng chế độ dùng nó. Lượt đầu tự khôi phục do probe đọc nhầm biểu diễn vạch T_x. Sửa probe, chạy lại cùng ba image và nghiệm thu đạt.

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

- 2026-12-05 — Bắt đầu chỉnh Overview Giờ: giữ KPI trên các giờ đã tổng hợp, thêm giờ đang tích lũy từ API Phút vào biểu đồ và căn vạch chia theo giờ UTC.

- 2026-12-05 — Hoàn thành Overview Giờ LIVE và tự review. Biểu đồ cộng các phút đã nhận của giờ hiện tại và chừa trống giờ vừa kết thúc trong khi chờ kết quả tổng hợp. KPI so sánh theo các giờ đã tổng hợp.

- 2026-12-05 — Triển khai Overview Giờ trên EKS Ohio. Image dùng dashboard đang chạy làm nền và cập nhật ba file Python của Overview.

- 2026-12-05 — Bỏ hai dòng chú thích KPI và giờ đang tích lũy trên Overview Giờ theo yêu cầu.

## Kết quả

- Lượt độ rộng cột Revision History: `python -m pytest api/tests -q -p no:cacheprovider` đạt 313 test, 25 bỏ qua. Cùng lệnh cho `dashboard/tests` đạt 319 test. Dùng thư mục `--basetemp` ngắn ngoài checkout khi chạy trên Windows.
- Ohio, 06/12/2026 lúc 11:00–11:01 UTC. `kubectl -n wikipulse rollout status deployment/<tên>` đạt cho `viwiki-continuity` (`12c22532cd56…`), `enwiki-continuity` (`e8c19389edb3…`) và `dashboard` (`5170752ff482…`). API trả HTTP 200 cho cả `5min` và `15min`, tổng revision khớp khi nhóm cùng khoảng UTC.
- AppTest trong pod dashboard, với API LIVE thật, xác nhận cả hai wiki dùng 15 phút/cột và mỗi wiki có 245 kỳ. enwiki xem từ 03/12 22:08:09 tới 06/12 11:00:37 UTC với 415.646 revision. viwiki xem từ 03/12 22:08:03 tới 06/12 11:01:00 UTC với 6.556 revision. T_x của cả hai mẫu là 04/12 10:18:39 UTC. Hai biểu đồ dùng cùng trục UTC và T_x, bộ chọn kỳ hiện đúng theo chế độ. `curl.exe -fsS https://wikipulse.recruitai.io.vn/_stcore/health` trả `ok`, trang gốc trả HTTP 200. Dữ liệu đối chiếu và digest đầy đủ trong `artifacts/ohio-revision-adaptive-20261206/` của worktree triển khai.

- Bỏ hai chú thích Overview Giờ: 26 ca pytest trong `test_hourly_history.py`, `test_overview_charts.py` và `test_overview_kpi.py` đều đạt. Rollout `deployment/dashboard` hoàn tất với digest `sha256:aeffa7454773d86d9beeb23a10d748f8ae7d13339ad661e2e48bb723a2905979`, pod Ready và HTTPS health trả `ok`. AppTest trong pod xác nhận cả hai wiki còn 4 biểu đồ, 4 KPI và điểm LIVE; hai dòng chú thích đã bỏ.

- Rollout Overview Giờ trên EKS Ohio: `kubectl -n wikipulse rollout status deployment/dashboard` hoàn tất, pod Ready 1/1 và `curl.exe -fsS https://wikipulse.recruitai.io.vn/_stcore/health` trả `ok`. Tag `overview-live-hour-20261205080749`, digest mới `sha256:c7da5ce19edb6103de3b1c9dfb2de5efb91b7be1ba96070a0e22f5d3df90de18`. Digest để khôi phục `sha256:ce9b71c406e46b8628a0d202a740edf815fd82ca8792a9d6de03390ee90f8d23`. Test dashboard trước rollout đạt 319 ca với `python -m pytest dashboard/tests -q -p no:cacheprovider --basetemp <thư_mục_tạm_mới>`. AppTest trong pod đối chiếu API Phút LIVE [08:00, 08:09) UTC: enwiki 1.438 chỉnh sửa, viwiki 18, cùng 9 dòng phút mỗi wiki. Edge qua HTTPS xác nhận ở cả hai wiki, hai biểu đồ xu hướng có các mốc 06:00, 07:00, 08:00 UTC và nhãn giờ 08:00 đang tích lũy 10/10 phút.

- Lượt Overview Giờ LIVE: `python -m pytest dashboard/tests -q -p no:cacheprovider --disable-warnings` → 319 passed. AppTest kiểm tra hai wiki, hai lần làm mới, phút thiếu, API lỗi, sang giờ, REPLAY và KPI. Kiểm tra preview qua `kubectl -n wikipulse port-forward service/api 18842:8000` và `streamlit run dashboard/app.py --server.port 18843 --server.headless true` với `DASHBOARD_API_URL=http://127.0.0.1:18842`. Đối chiếu `/api/v1/activity/range` trong [08:00, 08:05) UTC ngày 05/12: mỗi wiki có 5 phút, biểu đồ khớp 524 chỉnh sửa của enwiki và 11 của viwiki. Ảnh Edge ở khung 1440px và 410px xác nhận hai trục hiện 06:00, 07:00, 08:00 UTC và có điểm rỗng ở 08:00.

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
