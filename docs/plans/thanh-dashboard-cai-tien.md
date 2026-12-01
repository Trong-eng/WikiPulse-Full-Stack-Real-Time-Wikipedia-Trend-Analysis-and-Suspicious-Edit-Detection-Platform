Trạng thái: REVIEW · Owner: Thành · Reviewer: Final-Checker · Liên quan: BL-THANH-58, BL-THANH-47

## Mục tiêu

Cải tiến dashboard local theo đặc tả WikiPulse-Agent-Spec, giữ style hiện tại, sidebar theo PDF; phân biệt LIVE, continuity và publication.

## Phạm vi / Không làm

Dashboard và kiểm thử local; không đổi API/contract, T_x, dữ liệu hay triển khai AWS. Giữ thay đổi chưa commit trong worktree AWS và các tài liệu của người khác.

## Các bước

- [x] Đối chiếu dashboard, contract và worktree AWS; ghi rõ phần chưa có API.
- [x] Sidebar, favicon, Revision History: timeline và tách continuity/publication.
- [x] Overview và Trending: trình bày coverage, revision quan sát và xếp hạng đúng nguồn.
- [x] Suspicious Edits, System Status và kiểm thử hồi quy; chạy dashboard local.
- [ ] Người dùng review hiển thị trên trình duyệt; nghiệm thu phút khi Cassandra sẵn sàng.
- [x] Cải tiến sidebar: nhóm điều hướng thực, căn lề/chữ/icon và giữ hành vi các trang.
- [ ] Kiểm thử hồi quy, xác minh dịch vụ LIVE và mở dashboard để người dùng review.
- [x] Chỉnh sidebar, thanh công cụ System Status và bỏ các dòng người dùng chỉ định; kiểm thử local.

## Quyết định

- Chỉ dùng publication cho lịch sử khi cấu hình rõ; không suy continuity hay T_x từ publication.
- Chỉ vẽ các chỉ số sẵn có; chức năng cần API mới để lại ngoài phạm vi.

## Nhật ký

- 2026-12-01 — Rà soát screenshot cửa sổ hẹp: donut Overview bị cắt, nhãn Trending bị rút ngắn; mở rộng vùng hiển thị và xếp dọc biểu đồ đôi khi cần.
- 2026-12-01 — Bỏ ba dòng metadata và giải thích coverage trong tab Continuity theo yêu cầu người dùng.
- 2026-12-01 — Đổi nhãn nhóm kỳ và giá trị publication chưa biết thành dấu gạch; giữ thông báo chưa chọn publication phù hợp vì 404 không chứng minh chưa từng công bố.
- 2026-12-01 — Cập nhật mô tả Revision History và thông báo lỗi theo nội dung người dùng; 404 publication chỉ cho biết chưa chọn được bản phù hợp, không khẳng định nguồn chưa từng công bố.
- 2026-12-01 — Người dùng chọn lại sidebar nền xanh đậm sau khi thử nền trắng; khôi phục màu trước đó.
- 2026-12-01 — Thử sidebar nền trắng; đổi màu chữ, icon, mục đang chọn và đường phân cách cho phù hợp.
- 2026-12-01 — Tăng khoảng cách giữa logo và Workspace theo yêu cầu; không mở trình duyệt.
- 2026-12-01 — Điều chỉnh header Streamlit để logo và tên WikiPulse căn sát trên sidebar, vẫn giữ nút thu sidebar.
- 2026-12-01 — Người dùng báo nhóm cấu hình chưa xuống đáy; đối chiếu bundle Streamlit 1.43.2 thấy thêm SidebarBlockContainer giữa sidebar và VerticalBlock, sửa selector flex theo cấu trúc thực. Xem screenshot Edge xác nhận nhóm cấu hình ở sát đáy viewport; test sidebar 3 passed, Ruff đạt.
- 2026-12-01 — Sửa lại căn dưới: sidebar dùng flex theo chiều cao vùng hiển thị, nhóm cấu hình nhận khoảng trống phía trên; khi thiếu chiều cao vẫn cuộn được.
- 2026-12-01 — Căn giữa toggle tự động kiểm tra với nút Kiểm tra ngay trên System Status.
- 2026-12-01 — Dùng flex căn giữa logo và chữ WikiPulse, sửa selector wrapper Streamlit để nhóm cấu hình nằm dưới sidebar.
- 2026-12-01 — Chỉnh lề logo/tiêu đề/menu, khoảng cách nhóm và bố cục cấu hình dưới sidebar theo yêu cầu review; `pytest dashboard/tests/test_sidebar_navigation.py -q -p no:cacheprovider --basetemp=artifacts/sidebar-align-tests` → 3 passed; Ruff đạt, dashboard 8506 health OK. Chưa xác nhận bố cục bằng ảnh do browser không khả dụng.
- 2026-12-01 — Bỏ CSS khóa chiều rộng sidebar, rút ngắn nhãn auto refresh và đặt tự động kiểm tra cùng cột với nút kiểm tra ngay. `pytest dashboard/tests/test_sidebar_navigation.py dashboard/tests/test_system_status_history.py -q -p no:cacheprovider --basetemp=artifacts/sidebar-resize-tests` → 16 passed; Ruff đạt; dashboard 8506 và API LIVE 18086 health OK. Chưa thao tác kéo trên browser do công cụ browser không khả dụng.
- 2026-12-01 — Bắt đầu theo plan người dùng duyệt; kiểm tra worktree AWS có bổ sung publication opt-in chưa commit, giữ riêng và tích hợp có kiểm thử.
- 2026-12-01 — Review độc lập phát hiện KPI gap, lưu bộ lọc, timeline snapshot và readiness; đã sửa và kiểm thử lại. Registry 503 không phân biệt được chưa cấu hình với lỗi khác theo API hiện tại, nên giữ trạng thái chưa sẵn sàng thay vì khẳng định sai.
- 2026-12-01 — Người dùng duyệt plan điều chỉnh sidebar và yêu cầu chạy LIVE; tiếp tục trong plan này, giữ code dashboard chưa commit.
- 2026-12-01 — Thay radio bằng hai nhóm điều hướng thật, icon Material, căn lề và trạng thái trang; review độc lập phát hiện selector highlight sai và thiếu nhãn cho trình đọc màn hình, đã sửa. `pytest dashboard/tests -q -p no:cacheprovider --basetemp=artifacts/dashboard-sidebar-final`: 291 passed; `ruff check dashboard`: đạt. Browser trong phiên không khả dụng nên chưa xác nhận screenshot.
- 2026-12-01 — Kafka/Cassandra phục hồi từ volume hiện có; khởi động proxy và Spark với checkpoint hiện có. Collector gặp backpressure khi đọc bù rồi tự phục hồi; activity enwiki/viwiki đã tiến gần hiện tại. Dashboard LIVE `http://localhost:8506`, API 18086 health 200, Cassandra ready. AppTest qua API thật: 4 trang LIVE × 2 wiki không exception. Trending enwiki 60 phút trả 503 CAPACITY_EXCEEDED (>5.000 rows); các cửa sổ còn lại của hai wiki có kết quả mẫu. Chờ người dùng review sidebar, không kết luận đã xử lý giới hạn Trending.
- Phiên API 18086 có cấu hình continuity local nhưng chưa chọn publication (`HISTORY_NOT_FOUND`), vì vậy tab Publication chưa hiển thị được dữ liệu đóng băng trong phiên này.
- 2026-12-01 — Người dùng yêu cầu tinh chỉnh sidebar và lược bỏ các dòng mô tả; Apply changes chỉ kích hoạt khi wiki hoặc tự cập nhật có thay đổi chưa áp dụng.
- 2026-12-01 — Đã chỉnh sidebar, Apply changes, toolbar và bỏ các dòng chỉ định; `pytest dashboard/tests -q -p no:cacheprovider --basetemp=artifacts/sidebar-changes-final` → 293 passed; `ruff check dashboard` → đạt. Browser tự động không khả dụng nên chưa kiểm tra ảnh desktop/mobile; dashboard 8506 và API 18086 health OK.

- 2026-12-01 — Rà soát vùng hiển thị biểu đồ năm trang, tăng chiều cao và chuyển chú giải xuống dưới; xếp biểu đồ dọc khi màn hình hẹp. Kiểm tra ảnh Overview, Trending, Suspicious Edits, Revision History và System Status; AppTest với API thật kiểm tra Overview/Trending ngày và tháng cho viwiki. `pytest -p no:cacheprovider dashboard/tests -q --basetemp=artifacts/chart-display-final --tb=short` → 293 passed; `ruff check dashboard` → đạt. Publication chưa cấu hình nên chưa kiểm tra biểu đồ publication với dữ liệu thật.

## Kết quả

- `.venv\Scripts\python -m pytest -p no:cacheprovider dashboard/tests -q --basetemp=artifacts/dashboard-test-tmp5` → 290 passed; `.venv\Scripts\python -m ruff check dashboard` → All checks passed.
- API local `continuous-revisions` và `continuous-pages`, khoảng `[2026-11-29, 2026-11-30)` UTC: enwiki 160.252 revision, 50.681 có page ID; viwiki 7.151 revision, 868 có page ID; hai endpoint cùng số revision quan sát.
- Streamlit `127.0.0.1:8501`, API `127.0.0.1:18000`: continuity local đọc được cả hai wiki. Docker/Cassandra đang tắt, health 503 nên chưa nghiệm thu LIVE phút. Trình duyệt tự động báo không khả dụng, chưa có screenshot desktop/mobile; chờ người dùng review. Không đổi AWS hoặc thu nhận data mới.
- AppTest kết nối API thật: Overview viwiki ngày 29/11 hiển thị 7.151 revision và một kỳ Full, không lỗi; Trending viwiki hiển thị ranking thật. Khi khoảng bao gồm sau T_x và SSE observation đã cũ, API policy 2 trả 503; chọn ngày 29/11 để review Overview cho cả hai wiki, không bỏ qua gate.
- API chưa có diễn biến lịch sử theo cohort trang; chưa triển khai biểu đồ này. Các job recovery publication không phải worker T_x.
