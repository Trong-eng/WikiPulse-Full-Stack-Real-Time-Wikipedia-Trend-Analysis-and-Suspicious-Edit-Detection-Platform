Trạng thái: DONE · Owner: Thành · Reviewer: Mạnh · Liên quan: BL-THANH-54

## Mục tiêu

Lưu ảnh dashboard history bằng Browser với dữ liệu thật từ 3 tháng trở lên, ghi rõ giới hạn dữ liệu, rồi bàn giao cho Nhân các vị trí trong báo cáo cần cập nhật và đề xuất hình/bảng.

## Phạm vi / Không làm

Không sửa `docs/bao-cao-ky-thuat/` vì Nhân là owner. Không gọi số revision quan sát là toàn bộ sự kiện hoặc coverage đã xác minh. Giữ nguyên dịch vụ LIVE.

## Các bước

- [x] Pha 1 — Một subagent reviewer riêng đối chiếu report, code, plan và evidence; xác nhận checklist chương/mục và số liệu nào được phép mô tả.
- [x] Pha 2 — Mở dashboard qua Browser, kiểm tra wiki/khoảng UTC từ 3 tháng trở lên, coverage, kỳ partial và chụp ảnh; lưu ảnh/metadata, rồi gọi một subagent reviewer khác kiểm ảnh và tránh lộ định danh.
- [x] Pha 3 — Một subagent reviewer thứ ba kiểm handoff; ghi rõ vị trí, nội dung bổ sung và đề xuất sơ đồ/bảng/ảnh cho Nhân.

## Quyết định

- Báo cáo do Nhân sở hữu; kết quả của plan là evidence và handoff cụ thể, không phải chỉnh sửa chương báo cáo.
- Ảnh có thể dùng phạm vi 12 tháng đã nghiệm thu nếu UI còn đúng publication; caption nêu rõ `coverage=unverified` và kỳ partial.
- Mỗi pha dùng một reviewer subagent riêng, không dùng lại reviewer của pha trước.

## Nhật ký

- 2026-11-28 — Tạo plan theo yêu cầu; chưa chụp/lưu ảnh trong lượt triển khai này.
- 2026-11-28 — Pha 1 review độc lập đối chiếu report/code/plan/evidence; xác định các vị trí cần bàn giao ở Chương 4, 5 và 6. Không sửa report vì owner là Nhân.
- 2026-11-28 — Pha 2 dùng cặp ảnh `artifacts/acceptance-20261128/dashboard-history-3month-stable.png` và `artifacts/acceptance-20261128/dashboard-history-3month-coverage.png`, metadata tại `artifacts/acceptance-20261128/dashboard-history-3month.json`; ảnh được review độc lập, không lộ username/IP/comment.
- 2026-11-28 — Pha 3 hoàn tất handoff: tách LIVE khỏi publication history; bổ sung vị trí storage tại Chương 4; giữ bảng LIVE riêng; thêm bảng history 1/3/6/12 tháng ở Chương 5; ghi rõ ảnh chỉ là minh họa UI với `coverage=unverified`, một bucket partial và khoảng UTC cụ thể. BL-THANH-54 vẫn do Nhân nghiệm thu.
- 2026-11-28 — Bổ sung bảng vị trí và câu gợi ý bên dưới sau đối chiếu review. Ảnh giữ nguyên làm evidence giao diện tại thời điểm chụp; không dùng publication cũ để chứng nhận gate recovery mới. Ghi nhận giới hạn reader registry v2 tại BL-THANH-56 để báo cáo không mô tả trạng thái recovery hiện tại như đã nghiệm thu end-to-end.

## Kết quả

Hoàn tất handoff, không sửa `docs/bao-cao-ky-thuat/`. Evidence ảnh dùng cho bàn giao:

- `artifacts/acceptance-20261128/dashboard-history-3month-stable.png`
- `artifacts/acceptance-20261128/dashboard-history-3month-coverage.png`
- `artifacts/acceptance-20261128/dashboard-history-3month.json`

Ảnh là dashboard `enwiki` trên publication 12 tháng, đang xem `[2026-08-01T00:00:00Z, 2026-11-26T09:28:16Z)`, hiển thị `20,518,412` revision quan sát, một bucket partial và `coverage=unverified`. Đây là evidence giao diện, không phải số nghiệm thu 3 tháng; số 1/3/6/12 tháng phải lấy từ `docs/plans/thanh-nghiem-thu-lich-su.md` và receipt tương ứng. Handoff đã nêu rõ các vị trí Chương 4/5/6, sơ đồ hai luồng LIVE/history, bảng mốc history riêng và caption giới hạn. Report owner Nhân tự quyết định việc cập nhật và BL-THANH-54 vẫn chưa tự đóng.

### Vị trí bàn giao cho Nhân

Số dòng là vị trí trong bản report đang khảo sát, dùng cùng tên mục để tìm lại nếu file dịch chuyển. Chỉ bổ sung đoạn ngắn hoặc sửa câu đã lệch, giữ lời văn xung quanh.

| Vị trí hiện tại | Nội dung cần bổ sung hoặc làm rõ | Hình / bảng đề nghị |
| --- | --- | --- |
| Chương 4, `04-phan-tich-thiet-ke.tex:76`, Kiến trúc tổng quan | Phân biệt luồng LIVE qua Kafka/Spark/Cassandra với dữ liệu lịch sử lấy từ snapshot và bridge, gộp thành bản Parquet đã chốt rồi phục vụ riêng. | Một sơ đồ hai nhánh; registry chỉ nối vào phần trạng thái job, không nối như nguồn tính coverage. |
| Chương 4, `:154`, Thu thập dữ liệu trực tiếp; bổ sung trước phần REPLAY ở `:187` | Giải thích phần nối từ snapshot tới T0; khóa `(wiki, revision_id)`, giữ nguồn, xử lý chồng lấn; thời điểm SSE và thời gian revision có thể khác nhau. Chỉ mục LIVE là phần đối chiếu, không chứng minh toàn bộ stream đã đủ. | Có thể dùng cùng sơ đồ trên, tránh thêm hình lặp. |
| Chương 4, `:315`, Tổ chức lưu trữ dữ liệu | Thêm bản Parquet lịch sử đã chốt, số đếm theo ngày/tuần/tháng UTC và phiên bản; phân biệt với Parquet streaming và Cassandra LIVE. | Một bảng ngắn: nguồn dữ liệu, nơi đọc, chỉ số phục vụ, giới hạn. |
| Chương 4, `:411`, Phục hồi sau gián đoạn | Bổ sung checkpoint collector tùy chọn và các đường phục hồi phù hợp; job, pagination, checksum và điều kiện xuất/merge. Công việc hoàn tất vẫn có thể chưa xác minh đủ dữ liệu. | Sơ đồ trình tự nhỏ: registry → export → kiểm tra → merge → kiểm tra bản kết quả; có nhánh dừng khi không khớp. |
| Chương 4, `:453`, Các chức năng của API; câu ở `:481` | Thu hẹp câu “API không truy vấn trực tiếp Parquet” cho nhánh LIVE; mô tả ba endpoint revision/coverage/recovery của nhánh lịch sử. | Bảng endpoint ngắn hoặc thêm dòng vào bảng API đang có. |
| Chương 4, `:521`, Thiết kế dashboard | Giữ bốn đoạn hiện có, thêm đoạn “Lịch sử revision” sau System Status và sửa câu tổng số trang thành năm. Đặt ảnh history tại đoạn mới; không dùng ảnh history cho các chỗ trống Overview/Trending/Suspicious. | Hai ảnh đã bàn giao: chỉ số/khoảng UTC và coverage/trạng thái recovery. |
| Chương 5, `05-kiem-thu-danh-gia.tex:321` và `:353` | Bổ sung kiểm thử recovery/export/merge, thay đổi staging giữa merge, WAL, job sai trạng thái, phạm vi và phân trang; giữ phạm vi kiểm thử bốn trang cũ. Đối chiếu lệnh trước khi đổi số 233/43 ở bảng kiểm thử tự động. | Một bảng tình huống → kết quả mong đợi → evidence; tách số của các lệnh khác phạm vi. |
| Chương 5, sau phần LIVE ở `:475`, trước Đánh giá khả năng lưu trữ và truy vấn | Thêm bảng history 1/3/6/12 tháng từ plan nghiệm thu; không gộp vào bảng sự kiện LIVE. | Cột: mốc, wiki, khoảng UTC, revision đủ điều kiện quan sát, coverage, evidence. Không lấy số trên ảnh thay mốc 3 tháng. |
| Chương 6, `06-ket-luan.tex:41`, Hạn chế | Cập nhật câu cursor chỉ ở bộ nhớ để nêu mặc định và tùy chọn checkpoint; phân biệt registry phục hồi với checkpoint collector/Spark. Giữ giới hạn nguồn, khoảng chưa xác minh, kiểm thử local và reader registry v2 đang chờ sửa ở BL-THANH-56. | Không cần hình mới. |

### Câu bổ sung gợi ý

Ở phần thu thập/lưu trữ: “Dữ liệu lịch sử được lấy từ snapshot và phần nối với LIVE, sau đó gộp theo từng revision. Một revision có mặt ở nhiều nguồn chỉ được tính một lần. Bản ghi có mâu thuẫn hoặc chưa xác định được thời gian được giữ riêng để đối chiếu.”

Ở phần phục hồi: “Chỉ đưa kết quả phục hồi vào bản dữ liệu lịch sử khi công việc đã hoàn tất, đã đọc hết các trang kết quả và thông tin nguồn, khoảng thời gian, số bản ghi còn khớp. Hoàn tất công việc không đồng nghĩa với việc đã xác minh dữ liệu đầy đủ.”

Ở phần API: “API của các trang LIVE đọc dữ liệu từ Cassandra. Trang Lịch sử revision sử dụng bản Parquet đã chốt và hiển thị riêng khoảng thời gian, nguồn dữ liệu cùng trạng thái xác minh.”

Caption gợi ý cho cặp ảnh: “Trang Lịch sử revision của enwiki, xem từ 01/08/2026 00:00 UTC đến trước 26/11/2026 09:28:16 UTC, trên bản dữ liệu lịch sử 12 tháng. Số hiển thị là revision đủ điều kiện quan sát trong khoảng đã chọn; coverage chưa được xác minh và kỳ cuối chưa trọn tháng. Ảnh minh họa giao diện, không thay số liệu nghiệm thu mốc 3 tháng.”

Nguồn chính cho phần bridge là các plan con checkpoint, coverage/recovery, hợp nhất, API/dashboard và nghiệm thu được liên kết từ [plan tổng](final-checker-lich-su-revision.md). Gate bổ sung và giới hạn reader v2 nằm tại [plan recovery/publication](thanh-recovery-publication-gate.md#kết-quả). Các ảnh và receipt ở `artifacts/` đang được gitignore; handoff local này chưa làm chúng thành tài nguyên của bản report có thể build trên máy khác.
