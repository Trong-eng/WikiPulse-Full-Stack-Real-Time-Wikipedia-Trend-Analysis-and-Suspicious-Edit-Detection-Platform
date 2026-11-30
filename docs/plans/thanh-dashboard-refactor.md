Trạng thái: DONE · Owner: Thành · Reviewer: Final-Checker · Liên quan: W2-MANH-01, W3-MANH-01

## Mục tiêu

Refactor bốn trang Streamlit theo phong cách dashboard phân tích sáng, xanh dương, dùng dữ liệu API hiện có và kiểm tra trực quan theo từng pha.

## Phạm vi / Không làm

Giao diện, biểu đồ, kiểm thử và tài liệu dashboard; theo plan Overview mới, mở rộng API/contract activity sau review producer/consumer, không khẳng định lịch sử 12 tháng đã sẵn sàng. Tiến trình enwiki được giữ độc lập. Dữ liệu kiểm thử trực quan phải tổng hợp, không chứa danh tính.

## Các bước

- [ ] Trending mới — pha 1: chốt contract producer/consumer và review độc lập.
- [ ] Trending mới — pha 2: Spark, Cassandra và kiểm thử thống kê từng trang theo phút.
- [ ] Trending mới — pha 3: API xếp hạng theo khoảng, namespace, so hạng và lịch sử theo phút.
- [ ] Trending mới — pha 4: dashboard, hai biểu đồ xếp hạng và phân tán, chuỗi phút, bảng/panel.
- [ ] Trending mới — pha 5: kiểm thử tích hợp, review và người dùng review giao diện.

- [ ] Overview mới — pha 1: chốt contract và review producer/consumer.
- [ ] Overview mới — pha 2: API truy vấn theo khoảng 120 phút và review độc lập.
- [ ] Overview mới — pha 3: bộ lọc, KPI, so sánh và review screenshot.
- [ ] Overview mới — pha 4: bốn biểu đồ và review screenshot.
- [ ] Overview mới — pha 5: kiểm thử tích hợp, review cuối và evidence.

- [ ] Pha 1: theme chung và Overview; subagent review mã và screenshot desktop/màn hình hẹp.
- [ ] Pha 2: Trending, Suspicious Edits; subagent review ý nghĩa dữ liệu và screenshot.
- [ ] Pha 3: System Status và tính nhất quán; subagent review các trạng thái và screenshot.
- [ ] Pha 4: kiểm thử, review tổng thể, evidence và tài liệu.

## Quyết định

- Với đợt refactor ban đầu giữ API hiện tại; plan Overview mới cho phép bổ sung endpoint activity theo khoảng sau khi producer/consumer review. Biểu đồ mô tả đúng phạm vi dữ liệu được trả về, không suy diễn tổng toàn bộ.
- Kiểm thử giao diện dùng API giả lập với dữ liệu tổng hợp, môi trường và cổng riêng.
- Theo yêu cầu người dùng, các lần chạy REPLAY dùng mẫu ít dữ liệu để demo hoặc nghiệm thu phải chọn dữ liệu có thời gian sự kiện trải ít nhất 24 giờ; ghi mốc đầu/cuối và nguồn. Không coi việc trải 24 giờ là bằng chứng dữ liệu liên tục hoặc đầy đủ. Fixture đơn vị nhỏ vẫn được dùng để kiểm tra logic riêng lẻ.

## Nhật ký

- 2026-11-27 — Người dùng xác nhận hoàn tất đợt refactor hai trang cuối, yêu cầu chuyển owner plan sang Thành và đánh dấu DONE. Các mục review và giới hạn kỹ thuật trước đó vẫn giữ nguyên cùng evidence và backlog liên quan.
- 2026-11-27 — Bắt đầu refactor Suspicious Edits và System Status theo plan; giữ thang điểm contract 0–100, không giả định điểm tối đa thực tế 60; mỗi pha có review và REPLAY demo trải tối thiểu 24 giờ.
- 2026-11-27 — Bổ sung bộ lọc bot/tín hiệu trước limit cho API; dashboard thêm KPI, biểu đồ điểm theo giá trị thực, tìm kiếm và chi tiết chọn dòng. System Status thêm kiểm tra 10/30/60 giây và lịch sử trong phiên. Review độc lập phát hiện và đã sửa phản hồi sai scope, lựa chọn stale, health mâu thuẫn, khoảng trống trong biểu đồ và `is_minor=None`.
- 2026-11-27 — Ghi nhận yêu cầu REPLAY mẫu ít dữ liệu phải trải ít nhất một ngày; mẫu 300 edit trong khoảng hai phút đã dùng trước đó không đáp ứng yêu cầu này và không dùng làm bằng chứng thay thế cho lượt REPLAY mới.
- 2026-11-27 — Bắt đầu nghiệm thu Trending giai đoạn 2 theo plan đã duyệt; tạo Cassandra kiểm thử riêng, giới hạn tài nguyên, không thay đổi pipeline enwiki. Review pha 1 ghi nhận bảng xếp hạng 15/30/60 phút chưa có retention và giới hạn 5.000 trang có thể gây lỗi trên tập dữ liệu lớn; cần đo và xử lý trước khi bật lâu dài.
- 2026-11-27 — Pha cấu hình đã thêm `SPARK_TRENDING_V2_ENABLED` vào `.env.example` và Compose, mặc định 0; `pytest tests/test_deployment.py -q -p no:cacheprovider --tb=short` → 3 passed. Subagent review contract/cấu hình không ghi nhận lỗi chặn; ghi nhận retention và giới hạn 5.000 cần đánh giá khi đo tải. Ghi chú trước đây về Compose chưa forward là trạng thái lịch sử, nay đã thay đổi.
- 2026-11-27 — Cassandra riêng: test v2 namespace/thời lượng, upsert, TTL và API 5 phút legacy → 3 passed; test partition 60 phút 5.000/5.001 → 1 passed. Spark Docker riêng: test checkpoint, event trễ và watermark cho minute/60 phút → 2 passed. Subagent review xác nhận phạm vi kiểm thử; chưa chứng minh retry giữa batch hoặc mọi cửa sổ dài. REPLAY fixture 11 event qua Kafka → Spark → Cassandra → API: reviewer đối chiếu count theo trang/phút của enwiki và viwiki khớp; chưa phải benchmark tải.
- 2026-11-27 — REPLAY mẫu Bronze thật đã pseudonymize: 300 edit enwiki trong khoảng 10:00–10:02 UTC, 290 trang. Reviewer đối chiếu Top-100, số sửa, byte, điểm và 104 bucket phút khớp cho cả bốn khoảng; mẫu chưa kiểm biên thời lượng. Bản đo `lastProgress` mỗi 2 giây trên Spark lab 1 CPU/3 GB ghi nhận batch v2 60 phút 37.533 ms và 30 phút 29.369 ms so với trigger 10.000 ms; vì có thể bỏ sót batch và baseline/v2 chưa khởi tạo giống nhau, đây chỉ là smoke có dấu hiệu trễ, chưa chứng minh throughput ổn định hoặc đủ điều kiện bật production.
- 2026-11-27 — Theo yêu cầu, ẩn metadata/xếp hạng tạm tính trên Trending và sửa khởi tạo bộ chọn trang so sánh để tránh cảnh báo Session State; kiểm thử hai trường hợp Trending và Ruff đều đạt.
- 2026-11-27 — Review độc lập Trending: neo cửa sổ LIVE theo đầu phút UTC hiện tại và REPLAY theo activity mới nhất; từ chối index có partition rỗng, chặn trộn LIVE/REPLAY ở chuỗi phút. Cột thay đổi nội dung giữ số byte để sắp xếp đúng. User tự review giao diện; chưa kiểm chứng Cassandra thật hoặc benchmark Spark v2.
- 2026-11-27 — Người dùng cho phép hiển thị tên người dùng/IP trong ứng dụng nội bộ; cập nhật quy tắc AGENTS và làm rõ title/page_key có thể chứa thông tin đó, không mở rộng schema người sửa thô.
- 2026-11-27 — Review contract kỹ thuật producer/consumer cho Trending: minute bucket sparse, 15/30/60 phút tính độc lập, 5 phút giữ legacy; TTL 24 giờ tính từ lần ghi/upsert, checkpoint mới có thể đọc lại Silver sẵn có. Cần benchmark cửa sổ trượt 60 phút và review quyền ownership trước DONE.
- 2026-11-27 — Bắt đầu plan Trending theo phương án B: thống kê mỗi trang theo phút độc lập, xếp hạng 5/15/30/60 phút, giữ nguyên tiến trình enwiki và thay đổi chưa commit.
- 2026-11-27 — Ẩn hai nhãn dropdown Overview và bỏ chú thích bot/ẩn danh theo yêu cầu; giữ bộ chọn và phép tính.
- 2026-11-27 — Theo yêu cầu, đổi nền ứng dụng/sidebar sang trắng; trục biểu đồ hoạt động nêu rõ chỉ số đang chọn và kiểm thử chuyển cả ba chỉ số.
- 2026-11-27 — Theo yêu cầu, bỏ các dòng thông tin và chú thích tổng hợp trên Overview; không thay đổi phép tính KPI/so sánh.
- 2026-11-27 — Triển khai Overview mới và endpoint activity/range. Review subagent cho contract, API, tính toán KPI và biểu đồ; sửa timestamp epoch, kiểm thử dữ liệu Cassandra sai và review lại. User yêu cầu tự review Browser, nên không chạy Browser ở vòng cuối và chờ user đánh giá giao diện.
- 2026-11-27 — Review contract kỹ thuật bởi subagent theo góc producer và consumer: thống nhất khoảng UTC [start,end), tối đa 120 phút, cửa sổ duy nhất một phút, không suy coverage từ số dòng; chưa thay thế xác nhận của thành viên theo ownership. Endpoint đang được review độc lập, chưa kiểm chứng Cassandra thật.
- 2026-11-27 — Bắt đầu plan Overview mới theo yêu cầu; API theo khoảng cần review producer/consumer, dữ liệu lịch sử dài hạn ngoài phạm vi.
- 2026-11-27 — Thay mô tả bốn trang bằng nội dung do người dùng cung cấp.
- 2026-11-27 — Theo yêu cầu, bỏ dòng cảnh báo hiển thị trên Suspicious Edits; giữ ý nghĩa điểm rủi ro và contract API.
- 2026-11-27 — Theo yêu cầu, ẩn các dòng metadata và chú thích được liệt kê tại bốn trang/sidebar; đổi nhãn nút làm mới thành “Xác nhận”.
- 2026-11-27 — Bắt đầu theo plan đã duyệt; các thay đổi ingestion và backlog đang có được giữ nguyên.
- 2026-11-27 — Triển khai bốn trang, review mã độc lập từng pha; sửa giữ lựa chọn khi làm mới, thông báo sau lọc bot, che dữ liệu lỗi/health và kiểm tra risk reason theo contract.
- 2026-11-27 — Review ảnh trực tiếp bằng Browser với API giả lập, desktop và màn hình 390 × 844 cho Overview/System Status; phát hiện và sửa nhãn KPI bị cắt, nhãn trục trùng và biểu đồ lý do quá thấp. Đã xem bốn trang ở desktop. Subagent không truy cập được Browser trong phiên của mình và ảnh chưa được lưu thành artifact; chưa hoàn thành review screenshot độc lập và chưa kiểm tra mọi trạng thái ở màn hình hẹp.

## Kết quả

- 2026-11-27 — User xác nhận hoàn tất plan refactor và tiếp nhận ownership Thành. Trạng thái DONE ghi nhận xác nhận này; các checkbox cũ chưa có evidence vẫn giữ nguyên, và các vấn đề vận hành Trending v2 tại `BL-MANH-01`/`BL-MANH-02` vẫn mở.
- 2026-11-27, hai trang cuối: API non-integration `pytest api/tests -q -p no:cacheprovider -m 'not integration'` → 112 passed; dashboard `pytest dashboard/tests -q -p no:cacheprovider` → 118 passed, gồm test xóa pause khi mất dòng và detail sai wiki; test API lọc bot/tín hiệu trước limit với Cassandra thật → 1 passed. Ruff đạt. User tự review Browser; plan tiếp tục REVIEW.
- REPLAY nghiệm thu riêng: 450 revision tái dựng từ snapshot MediaWiki History, pseudonymize, 2026-10-01 00:00:00 → 2026-10-02 00:59:59 UTC (89.999 giây); mẫu thưa, không chứng minh coverage. Spark parser xác nhận 0 invalid; API thực tại cổng 18821 trả 38 dòng không bot trong 15 phút cuối, 5 LARGE_DELETION, 8 REVERT_PATTERN và 27 ANONYMOUS_EDIT (có thể trùng). Streamlit cổng 18822 health OK; AppTest kết nối API thật hiển thị 38 dòng và System Status không exception. Môi trường riêng dùng Trending v2 tắt, không ảnh hưởng pipeline enwiki đang chạy.
- 2026-11-27, Trending giai đoạn 2: Compose đã forward `SPARK_TRENDING_V2_ENABLED` mặc định 0; test cấu hình 3 passed. Cassandra thật trong lab riêng: 12 integration tests passed trước tối ưu sink; các kiểm thử v2 được chạy lại sau tối ưu. API non-integration sau tối ưu: 111 passed; dashboard: 96 passed; Ruff đạt. REPLAY 300 edit enwiki đã pseudonymize chạy Kafka → Spark → Cassandra → API, reviewer độc lập xác nhận Top-100 và 104 bucket phút khớp mẫu đầu vào trên cả 4 khoảng. Mẫu trải khoảng 2 phút, không chứng minh biên 15/30/60 phút hoặc toàn bộ enwiki.
- 2026-11-27, hiệu năng: sink v2 dùng các mẻ tối đa 128 request và concurrency 16, index sau khi ghi dữ liệu; review độc lập không thấy lỗi chặn, tổng bộ nhớ chưa bounded theo số partition. Đo 1.000 dòng tổng hợp tại store cũ 18,165 s, mới 2,152 s ở hai lượt riêng; không phải benchmark Spark. Trong smoke Spark sau tối ưu, batch 60 phút quan sát được 21.946 ms so với trigger 10.000 ms; sampling `lastProgress` có thể bỏ sót batch và không đủ so sánh throughput ổn định. `BL-MANH-01` và `BL-MANH-02` còn mở; mặc định v2 vẫn tắt. Các dòng cũ bên dưới về Compose/chưa có Cassandra thật là evidence lịch sử trước lần nghiệm thu này.
- 2026-11-27, Cassandra sau tối ưu: `CASSANDRA_IT_HOST=127.0.0.1 CASSANDRA_IT_PORT=19043 pytest api/tests/test_cassandra_integration.py -q -p no:cacheprovider -k 'trending_v2 or page_activity'` → 4 passed, 8 deselected. Test mới inject lỗi giữa hai mẻ với Cassandra thật rồi retry → 1 passed, 12 deselected; xác nhận index chưa tạo sau lỗi và 150 dòng đúng sau retry, chưa mô phỏng network future lỗi. Streamlit nghiệm thu cổng 18814, API 18813, Cassandra 19043: health OK; dữ liệu REPLAY thật đã pseudonymize. Cổng và container lab chỉ là môi trường cục bộ, không phải triển khai production.
- Trending: `.\.venv\Scripts\python.exe -m pytest dashboard/tests -q -p no:cacheprovider --tb=short --disable-warnings` → 96 passed; `.\.venv\Scripts\python.exe -m pytest api/tests -q -p no:cacheprovider -m 'not integration' --tb=short --disable-warnings` → 108 passed, 8 deselected; `.\.venv\Scripts\ruff.exe check dashboard api shared/wikipulse_core/serving.py processing/spark` → All checks passed; `git diff --check -- AGENTS.md api dashboard processing/spark shared/wikipulse_core/serving.py storage/cassandra/schema.cql docs/contracts.md docs/data-dictionary.md` → exit 0. Review dashboard độc lập chưa phát hiện lỗi nghiêm trọng còn lại; chưa thay thế review của người dùng trên trình duyệt.
- `SPARK_TRENDING_V2_ENABLED` mặc định tắt, chưa được Compose chuyển từ `.env`; cần benchmark state/độ trễ và tích hợp cấu hình trước khi chạy thực. Chưa kiểm thử Cassandra thật hoặc kiểm tra timer trên trình duyệt, chưa đủ điều kiện DONE. API giả lập local đã có dữ liệu Trending v2 tổng hợp để phục vụ xem thử; không phải dữ liệu thật.
- Overview mới: `\.venv\Scripts\python.exe -m pytest dashboard/tests -q -p no:cacheprovider --tb=short --disable-warnings` → 82 passed; `\.venv\Scripts\python.exe -m pytest api/tests -q -p no:cacheprovider -m 'not integration' --tb=line --disable-warnings` → 90 passed, 8 deselected; `\.venv\Scripts\ruff.exe check dashboard api shared/wikipulse_core/serving.py` → All checks passed; `git diff --check` → exit 0.
- Endpoint range đã được review trên test giả lập, chưa xác minh với Cassandra thật; timer thực 60 giây chưa được kiểm chứng trong Browser. User tự review giao diện; không xem screenshot subagent là đã đạt. Giữ REVIEW chờ các evidence còn thiếu và review theo ownership.
- `\.venv\Scripts\python.exe -m pytest dashboard/tests -q -p no:cacheprovider --tb=short` → 54 passed, 45 warnings thư viện (Streamlit/NumPy/Altair).
- `\.venv\Scripts\ruff.exe check dashboard` → All checks passed; `git diff --check` → exit 0.
- UI kiểm tra bằng API synthetic local tại cổng 18761 và Streamlit tại 18762, chạy `\.venv\Scripts\python.exe artifacts/dashboard-visual-review/run_harness.py`; helper nằm trong `artifacts/` bị gitignore, chỉ tồn tại tại máy này.
- Còn thiếu: screenshot được lưu để tái hiện và subagent review độc lập ảnh từng pha; review responsive toàn bộ trang, empty/error, dark theme và xác nhận chạy với API thật. Chưa đánh dấu DONE.
