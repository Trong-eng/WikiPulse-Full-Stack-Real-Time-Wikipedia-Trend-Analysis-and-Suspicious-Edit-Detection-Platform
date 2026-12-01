Trạng thái: DONE · Owner: Thành · Reviewer: Final-Checker · Liên quan: BL-THANH-54

## Mục tiêu

Cập nhật báo cáo kỹ thuật theo project hiện tại, ưu tiên Chương 4 và 5; giữ văn phong gốc, dùng sơ đồ và bảng khi hữu ích.

## Phạm vi / Không làm

Chương 2 bổ sung kiến thức cần thiết; chương khác chỉ sửa mâu thuẫn trực tiếp. Không khẳng định EKS, nguồn hoặc khoảng dữ liệu chưa được nghiệm thu là hoàn tất. Không commit/push.

## Các bước

- [x] Pha 1: đối chiếu report, code, contract và evidence; subagent review.
- [x] Pha 2: cập nhật Chương 4, cơ sở lý thuyết cần thiết và sơ đồ; subagent review trên ảnh render.
- [x] Pha 3: cập nhật Chương 5 và bảng kiểm thử theo evidence; subagent review.
- [x] Pha 4: rà soát toàn văn, biên dịch, kiểm tra PDF trực quan; subagent review cuối.

### Đợt bổ sung theo rà soát báo cáo

- [x] Pha 1: bổ sung lịch sử, T_x và sơ đồ; reviewer đối chiếu nội dung và ảnh sơ đồ.
- [x] Pha 2: bổ sung công thức, lưu trữ và API; reviewer đối chiếu với mã. Ảnh dashboard chuyển sang sau khi triển khai AWS theo quyết định của người dùng.
- [x] Pha 3: đối chiếu evidence, đồng bộ các chương và biên dịch PDF hiện tại; reviewer đối chiếu số liệu với evidence.

## Quyết định

- Đóng demo local không đồng nghĩa T_x thực đã bắt kịp hay EKS được nghiệm thu; registry publication chưa cấu hình trong demo.
- Sơ đồ lưu nguồn chỉnh sửa và PDF; không đưa dữ liệu định danh thật vào tài liệu.
- Người dùng sẽ tự bổ sung ảnh năm trang dashboard sau khi triển khai AWS; review PDF có các ảnh đó thuộc công việc sau, không thuộc phạm vi đóng plan hiện tại.

## Nhật ký

- 2026-11-30 — Theo quyết định của người dùng, đóng plan với phạm vi báo cáo hiện tại; chuyển việc bổ sung ảnh dashboard và review PDF có ảnh sang sau khi triển khai AWS.
- 2026-11-30 — Điều chỉnh nội dung theo reviewer pha 2; biên dịch lại bằng `compile_latex.py docs/bao-cao-ky-thuat/main.tex --compiler texlive --engine xelatex` thành công, `git diff --check` sạch; log không có Overfull hbox hay reference/citation chưa giải quyết. Pha 2 và 3 chưa đóng vì còn thiếu ảnh dashboard và review bản PDF có các ảnh đó.
- 2026-11-30 — Đợt bổ sung: reviewer pha 1 xác nhận luồng bridge và bù Gap đã tách rõ; reviewer pha 2 đối chiếu công thức và API với mã, đề xuất làm rõ lưu trữ tùy cấu hình và cách tính khi thiếu thông tin; reviewer pha 3 đối chiếu số liệu kiểm thử với evidence. Công cụ xem dashboard bị bộ duyệt tự động từ chối do hệ thống nhận diện mục tiêu đang tạm dừng, nên chưa chụp và review ảnh năm trang.
- 2026-11-30 — Bắt đầu đợt bổ sung ba pha theo review mới: pha 1 lịch sử/T_x và sơ đồ; pha 2 công thức, kho/API và dashboard; pha 3 evidence, đồng bộ và PDF. Mỗi pha có reviewer độc lập; giữ nguyên kết quả đợt trước.
- 2026-11-30 — Pha 4: reviewer độc lập xem ảnh PDF các trang 30, 31, 37, 48–51; sửa chú thích bị ngắt dòng, bổ sung giới hạn EKS và phạm vi health. Reviewer xem lại ảnh sau sửa ở trang 37, 39, 48, 50, không thấy cắt lề/chồng chữ. `compile_latex.py ... --compiler texlive --engine xelatex` exit 0; log không có cảnh báo reference/citation chưa giải quyết hoặc Overfull hbox; `git diff --check` sạch.
- 2026-11-30 — Pha 2: reviewer độc lập xem ba ảnh sơ đồ, xác nhận sửa các điểm nguồn snapshot, health API/Cassandra, điều kiện conflict và bố cục; cập nhật lời văn về ACK, ngoại lệ và phạm vi sơ đồ. Chờ kiểm tra hình trên PDF kích thước trang thực.
- 2026-11-30 — Pha 3: reviewer độc lập đối chiếu các con số với evidence, xác nhận các lượt không cộng trùng; đã sửa câu thừa chữ và tách rõ test dữ liệu đến muộn khỏi lượt kết hợp hai wiki. Chờ kiểm tra PDF trực quan.
- 2026-11-30 — Reviewer pha 1 đối chiếu report với code, contract và plan: phát hiện mô tả bốn trang, API chỉ Cassandra, cửa sổ 5 phút và checkpoint chỉ bộ nhớ đã lạc hậu; xác nhận số 1/3/6/12 tháng và giới hạn publication, policy 2 và EKS. Phạm vi và các vị trí cụ thể được chuyển sang các pha chỉnh sửa.
- 2026-11-30 — Bắt đầu thực hiện plan bốn pha; phân công khảo sát, chương 5 và sơ đồ; giữ các kết quả/giới hạn theo evidence.

## Kết quả

Đã cập nhật nội dung và sơ đồ báo cáo, đối chiếu evidence, thực hiện review theo từng đợt như ghi ở Nhật ký và biên dịch `docs/bao-cao-ky-thuat/main.pdf` thành công. Ảnh dashboard và review PDF sau khi thêm ảnh được để lại cho sau triển khai AWS theo quyết định của người dùng; EKS và dữ liệu sau T_x không được coi là đã nghiệm thu đầy đủ. Không commit/push.
