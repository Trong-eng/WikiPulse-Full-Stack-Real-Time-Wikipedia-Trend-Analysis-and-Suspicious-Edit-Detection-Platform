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

### Đợt bổ sung chiều sâu kỹ thuật

- [x] Pha 1: Spark/Kafka và sơ đồ luồng; review nội dung và ảnh render.
- [x] Pha 2: Cassandra/API/dashboard/EKS và sơ đồ; review nội dung và ảnh render.
- [x] Pha 3: kiểm thử/evidence, đồng bộ các chương, biên dịch và review PDF.

### Đợt bổ sung benchmark chỉnh sửa đáng ngờ

- [x] Bổ sung điều kiện và cách tính điểm V2 trong Chương 4.
- [x] Trình bày cách so sánh và kết quả theo từng wiki, từng nguồn trong Chương 5. Ghi quyết định giữ V1 trong Chương 6.
- [x] Review độc lập sau khi hoàn thành cả ba chương, sửa góp ý và kiểm tra lại PDF.

### Đợt bổ sung thử nghiệm học máy

- [x] Cập nhật mô tả Logistic Regression và Isolation Forest ở Chương 3 và 4.
- [x] Bổ sung sơ đồ kiểm thử và hai bảng kết quả ở Chương 5.
- [x] Cập nhật kết luận, biên dịch, review độc lập một lần rồi kiểm tra PDF cuối.

## Quyết định

- Đóng demo local không đồng nghĩa T_x thực đã bắt kịp hay EKS được nghiệm thu; registry publication chưa cấu hình trong demo.
- Sơ đồ lưu nguồn chỉnh sửa và PDF; không đưa dữ liệu định danh thật vào tài liệu.
- Người dùng sẽ tự bổ sung ảnh năm trang dashboard sau khi triển khai AWS; review PDF có các ảnh đó thuộc công việc sau, không thuộc phạm vi đóng plan hiện tại.

## Nhật ký

- 2026-12-06 — Cập nhật bảng phân công ở Chương 1 theo nội dung người dùng cung cấp. Biên dịch bằng `latexmk -xelatex -interaction=nonstopmode -halt-on-error main.tex` với thư mục đầu ra riêng, exit 0. Đối chiếu đủ năm dòng và bố cục ở trang in 3, trang PDF 13, rồi cập nhật PDF trong thư mục báo cáo.

- 2026-12-05 — Bổ sung chiều sâu Chương 4–5 sau lượt rà soát WikiPulse. Xuất năm sơ đồ Draw.io, giải thích (T_x), ACK, phương pháp tính điểm và liên kết thiết kế với kết quả kiểm thử.

- 2026-12-05 — Đồng bộ nội dung báo cáo đợt 3, lấy năm sơ đồ từ các tệp Draw.io người dùng cung cấp và chèn chín ảnh dashboard ở thư mục `hinh/`. Giữ bản review ở local.

- 2026-12-05 — Cập nhật các mục về Amazon EKS trong Chương 6 theo đoạn người dùng cung cấp. Xuất PDF cho hai sơ đồ Draw.io mới.

- 2026-12-05 — Đối chiếu phần Giờ và Revision History với bản dashboard trên Ohio, cập nhật Chương 4–6, sơ đồ nguồn và bảng kiểm thử. Báo cáo giữ ở local.

- 2026-12-05 — Bổ sung cơ chế ghi và dọn mốc ACK ở Chương 4, sự cố và kết quả khôi phục Ohio ở Chương 5, giới hạn và hướng theo dõi dung lượng ở Chương 6. Dùng số đo từ plan khôi phục collector. Báo cáo giữ ở local.

- 2026-12-04 — Chuyển phần phương pháp cập nhật T_x từ worktree về workspace chính. Cập nhật Chương 4–6 và sơ đồ Ohio theo quy tắc bù từ T_x khi gặp Gap.

- 2026-12-04 — Bổ sung hướng lưu Parquet dài hạn trên Amazon S3 vào mục 6.3. Giữ cơ sở dữ liệu phục vụ truy vấn và trạng thái T_x, thử đọc lại và đối chiếu bản ghi trước khi thu nhỏ phần lưu trữ Spark. Biên dịch XeLaTeX thành công, kiểm tra trang 71 của bản PDF 72 trang trong `artifacts/report-ohio-20261204/final/main.pdf`.

- 2026-12-04 — Dọn 126 tệp tạm của bản build báo cáo, cache kiểm thử và kubeconfig của cụm Singapore đã hủy. Kiểm SHA-256 của PDF bàn giao khớp trước và sau khi dọn. Gỡ 32 container kiểm thử WikiPulse đã dừng bằng `docker rm` không kèm cờ xóa volume. Docker còn đủ 101 volume và các container của stack LIVE cục bộ.

- 2026-12-04 — Hoàn tất cập nhật Chương 4–6 theo nghiệm thu EKS Ohio. Xuất lại hai sơ đồ từ draw.io, thêm bảng kiểm thử hai wiki và ghi phạm vi phục hồi PostgreSQL. Một subagent rà ngôn ngữ và bảy trang PDF nháp. Đã sửa mô tả Kafka, kết nối WebSocket, cách diễn đạt phép thử khởi động lại và căn trái bảng. Hai ảnh dashboard có sẵn thiếu thông tin nhận diện môi trường trong ảnh nên chưa đưa vào báo cáo. Biên dịch XeLaTeX bằng `latexmk -xelatex -interaction=nonstopmode -halt-on-error -outdir=<thu-muc-build> main.tex` thành công. Bản 72 trang nằm ở `artifacts/report-ohio-20261204/final/main.pdf` trong worktree scoring; kiểm trực quan Hình 4.9, Hình 4.12 và Bảng 5.16.

- 2026-12-04 — Bắt đầu đợt cập nhật báo cáo theo kết quả nghiệm thu EKS Ohio. Phạm vi gồm Chương 4–6, hai sơ đồ hiện có và một lượt review cuối.

- 2026-12-03 — Hoàn tất quy trình benchmark và bảng so sánh bốn phương pháp. Hai lượt rà ẩn điểm đã xử lý đủ 96 mẫu mới của Isolation Forest, đồng thuận 86 mẫu. Kết quả cập nhật 28/160 ở enwiki và 4/160 ở viwiki, với 57 và 64 mẫu chưa đủ căn cứ. Đối chiếu bốn dòng trong bảng với tệp số liệu, render sơ đồ và bảng, kiểm tra lại văn bản và liên kết của toàn PDF.
- 2026-12-03 — Bổ sung quy trình benchmark đầy đủ trong Chương 5 và hoàn tất đánh giá Isolation Forest trên 96 mẫu mới, dùng cùng cửa sổ và nhãn ẩn điểm.
- 2026-12-03 — Đã bỏ tham chiếu Markdown ở nguồn LaTeX và thay đường dẫn artifacts trong Chương 5 bằng thông tin về tập dữ liệu, cách gán nhãn, chọn mô hình và giới hạn kết quả. Biên dịch lại và xem ảnh các trang PDF 59–62. Kiểm tra văn bản toàn PDF và đích của 129 liên kết, xác nhận chỉ có 122 liên kết nội bộ và 7 địa chỉ tài liệu công khai.
- 2026-12-03 — Bắt đầu rà báo cáo theo yêu cầu đọc độc lập. Kiểm tra bản nguồn, phụ lục, hình và PDF để loại tham chiếu Markdown hoặc đường dẫn nội bộ cần mở khi đọc.
- 2026-12-03 — Hoàn thành bổ sung thử nghiệm học máy ở Chương 3–6. Một reviewer đối chiếu hai benchmark và ảnh PDF, xác nhận số liệu, cách tách hai phép đánh giá và bố cục. Đã sửa chú thích sơ đồ, cách diễn giải điểm, nhóm 40 mẫu cùng rà và ngắt trang Chương 3, rồi render lại bản cuối. Hai bảng khớp tệp số liệu, PDF có 69 trang và diff check sạch.
- 2026-12-03 — Bắt đầu bổ sung hai thử nghiệm học máy vào Chương 3–6. Biên dịch bản bàn giao ở thư mục riêng để giữ bản PDF hiện có.
- 2026-12-03 — Hoàn thành đợt bổ sung V1/V2. Reviewer đối chiếu bảng quy tắc và số liệu với cấu hình và kết quả benchmark, xem PDF ở các trang 38, 59, 60, 65, 66. Đã làm rõ cách gán nhãn, nguồn lịch sử và phạm vi thử V2 trên local. Biên dịch lại và kiểm tra các trang có chỉnh sửa.
- 2026-12-03 — Bắt đầu đợt bổ sung benchmark V1/V2 vào Chương 4, 5 và 6; giữ văn phong gốc, chỉ review độc lập sau khi có bản PDF đủ nội dung.
- 2026-12-03 — Theo yêu cầu chỉ sửa lỗi biên dịch, đã tái hiện lỗi hai hình không tồn tại trong Chương 4: `design-docker-compose.pdf` và `design-eks.pdf`; đối chiếu nguồn draw.io xác nhận tên đúng là `design-deployment.pdf` và `eks-deployment.pdf`. Chỉ sửa đường dẫn hình, giữ nguyên nội dung và caption. `compile_latex.py docs/bao-cao-ky-thuat/main.tex --compiler texlive --engine xelatex --output-directory artifacts/latex-syntax-check` exit 0, PDF tạo thành công; còn cảnh báo tham chiếu `fig:ec2-bootstrap` ở Chương 5, không sửa ngoài phạm vi. Diff check sạch.
- 2026-12-02 — Đã tái hiện lỗi `Illegal math \\discretionary` tại công thức user_hash do shorthand `"|` của babel tiếng Việt; thay cách viết chuỗi `"|"` bằng lệnh ký tự trong text math, giữ nguyên công thức. Đổi ba label hình bị trùng thành `fig:kafka-progress`, `fig:api-request`, `fig:eks-deployment`, không đổi nội dung/caption. `compile_latex.py docs/bao-cao-ky-thuat/main.tex --compiler texlive --engine xelatex` exit 0; log không có lỗi, nhãn trùng hoặc reference/citation chưa giải quyết; diff check hai file sạch.
- 2026-12-02 — Kiểm tra lỗi biên dịch Chương 4 sau chỉnh sửa của người dùng; chỉ sửa cú pháp LaTeX, giữ nguyên nội dung, tự review và biên dịch lại.
- 2026-12-02 — Hoàn thành ba pha bổ sung chiều sâu: reviewer đối chiếu Spark/Kafka, API/EKS và kiểm thử với mã/evidence. Review ảnh PDF phát hiện nhãn ACK sai chiều, đường trả JSON và kho snapshot dễ gây hiểu nhầm; đã chỉnh và kiểm tra lại ảnh. Làm rõ mẫu điểm có dấu hiệu hoàn tác, bổ sung kết quả thử EKS và diễn tập rollback, không coi publication là continuity LIVE. `latexmk -xelatex -interaction=nonstopmode -halt-on-error main.tex` trong `docs/bao-cao-ky-thuat` exit 0; không có Overfull hbox hay tham chiếu/citation chưa giải quyết. Hình dashboard tiếp tục do người dùng bổ sung sau AWS.
- 2026-12-02 — Bắt đầu đợt bổ sung chiều sâu kỹ thuật theo plan ba pha; giữ nguyên các ảnh dashboard để người dùng bổ sung, không suy nghiệm thu T_x trên EKS từ publication snapshot.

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

- 2026-12-05 — Hoàn tất bổ sung Chương 4–5 về hai nhánh dữ liệu, ACK, T_x, điểm V1/V2, quy trình benchmark, AP và các lượt kiểm thử EKS. Đối chiếu số vị trí và nhãn với kết quả benchmark đã lưu. Xuất năm PDF cùng tên, xác nhận hash của năm tệp Draw.io nguồn giữ nguyên. Biên dịch XeLaTeX thành công (85 trang) và xem năm sơ đồ tại các trang PDF 26, 31, 40, 56 và 72. Một subagent rà nội dung và bố cục. Đã đổi tên cột mô tả môi trường và làm rõ AP tính trên các mục xác định được trạng thái hoàn tác, sau đó dựng và kiểm tra lại PDF. Bản review local: `artifacts/report-ch4-ch5-review-20261205/main.pdf`.

- 2026-12-05 — Biên dịch XeLaTeX thành công (81 trang), đối chiếu năm PDF sơ đồ với nguồn Draw.io và xem chín ảnh dashboard ở trang PDF 48–53. LaTeX không dùng ảnh trong các thư mục `W1-Mạnh` và `W3-manh`. Subagent review bố cục, chú thích, nội dung Giờ/Ngày/Tháng, bù Gap và ACK, không phát hiện lỗi cản bàn giao. Nhãn `Hourly / daily / monthly` của sơ đồ nguồn được giữ theo Draw.io người dùng cung cấp và thuyết minh cạnh hình xác định chế độ Giờ lấy từ Cassandra. Hình ACK giữ TikZ theo phạm vi. Bản báo cáo review: `artifacts/report-dot-3-20261205/main.pdf`.

- 2026-12-05 — Xuất hai PDF từ các tệp Draw.io của người dùng, biên dịch XeLaTeX thành công (77 trang), kiểm tra hai sơ đồ và Chương 6 tại các trang PDF 45, 51, 73–75. Subagent xác nhận năm đoạn khớp yêu cầu, cấu hình Kafka phù hợp và sơ đồ hiển thị đầy đủ. Tệp nguồn `design-dashboard-sources.drawio` đang ghi `Minute-level data`; đã xuất đúng nhãn nguồn và ghi lưu ý về chế độ Giờ. Bản báo cáo để review: `artifacts/report-eks-chuong-6-20261205/main.pdf`.

- 2026-12-05 — Đối chiếu API Ohio từ pod dashboard. `GET /api/v2/hourly/overview` và `GET /api/v2/hourly/trending` trả dữ liệu cho hai wiki ở cả năm lựa chọn, với mốc giờ 04:00 UTC và thiếu một giờ ở kỳ hiện tại. API continuity dùng đúng khoảng do dashboard tính, trả HTTP 200, 32 kỳ theo giờ và các đoạn trạng thái cho mỗi wiki. Biên dịch XeLaTeX thành công, 77 trang. Đã kiểm tra bố cục ở các trang PDF 45, 48, 51, 70 và 75, gồm hai sơ đồ nguồn, mô tả cửa sổ và bảng kiểm thử. Bản review local: `artifacts/report-dashboard-gio-revision-20261205/main.pdf`.

- 2026-12-05 — Bản bổ sung sự cố collector Ohio dựng bằng XeLaTeX thành công, 77 trang. Đã xem trang PDF 29, 51, 70, 71 và 75 để kiểm mũi tên, chữ, bảng và ngắt trang. Bản review local: `artifacts/report-collector-ack-20261205/main.pdf`. Toàn bộ thay đổi giữ ngoài commit.

Đã cập nhật nội dung và sơ đồ báo cáo, đối chiếu evidence, thực hiện review theo từng đợt như ghi ở Nhật ký và biên dịch `docs/bao-cao-ky-thuat/main.pdf` thành công. Ảnh dashboard và review PDF sau khi thêm ảnh được để lại cho sau triển khai AWS theo quyết định của người dùng; EKS và dữ liệu sau T_x không được coi là đã nghiệm thu đầy đủ. Không commit/push.

Bản bổ sung V1/V2 dùng kết quả riêng của SSE và MediaWiki History cho enwiki và viwiki. Chương 6 ghi quyết định giữ V1 cho phiên bản hiện tại. Tái tạo PDF từ thư mục báo cáo bằng `latexmk -xelatex -interaction=nonstopmode -halt-on-error main.tex` (exit 0 trong lượt kiểm tra với thư mục đầu ra riêng). `pdfinfo main.pdf` xác nhận 67 trang trong bản bàn giao cục bộ. Bản biên dịch từ riêng nội dung của commit benchmark có 68 trang.

Đợt thử Logistic Regression và Isolation Forest được trình bày ở Chương 3–6. Bản PDF đã kiểm tra nằm ở `artifacts/report-scoring-ml-20261203/main.pdf`. Chạy `latexmk -xelatex -interaction=nonstopmode -halt-on-error -outdir=../../artifacts/report-scoring-ml-20261203 main.tex` từ thư mục báo cáo. Lệnh trả 0. Bản cuối có sơ đồ ở trang PDF 61 và hai bảng ở trang 62. Bản PDF có sẵn trong thư mục nguồn vẫn giữ nguyên.

Bản đọc độc lập ở `artifacts/report-self-contained-20261203/main.pdf`. Lệnh `latexmk -xelatex -interaction=nonstopmode -halt-on-error -outdir=../../artifacts/report-self-contained-20261203 main.tex` chạy từ thư mục báo cáo, trả 0. PDF 69 trang. Rà nguồn LaTeX, văn bản PDF và đích liên kết không thấy tham chiếu Markdown hay đường dẫn tới kết quả cục bộ.

Bản benchmark đầy đủ nằm trong `artifacts/report-benchmark-complete-20261203/main.pdf` ở worktree scoring. Biên dịch bằng `latexmk -xelatex -interaction=nonstopmode -halt-on-error -outdir=<thu-muc-build> main.tex` từ thư mục báo cáo, trả 0. Bản 70 trang có sơ đồ ở trang PDF 60 và bảng so sánh ở trang 63. Kiểm tra bố cục, tham chiếu, văn bản và liên kết đạt. Bản PDF đang có trong thư mục nguồn vẫn giữ nguyên.
