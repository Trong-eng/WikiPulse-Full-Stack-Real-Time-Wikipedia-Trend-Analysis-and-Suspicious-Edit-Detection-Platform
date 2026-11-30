Trạng thái: DONE · Owner: Thành · Reviewer: Final-Checker · Liên quan: BL-THANH-45, BL-THANH-48, plan tổng final-checker-lich-su-revision

## Mục tiêu

Hợp nhất revision theo wiki/revision_id có provenance và tính lại batch idempotent.

## Phạm vi / Không làm

Không giả định revision bao gồm toàn bộ event SSE hoặc đủ trường tái dựng mọi chỉ số.

## Các bước

- [x] Pha 1: chốt contract xung đột/ẩn/xóa, provenance và khóa; producer/consumer review.
- [x] Pha 2: hợp nhất nhiều nguồn và phân loại bản ghi xung đột; subagent review.
- [x] Pha 3: batch tính lại số revision, publication có phiên bản và idempotent; review.
- [x] Pha 4: test overlap, retry, lỗi giữa batch, watermark và ẩn/xóa; review, báo cáo và dừng.

## Quyết định

- Không cộng trực tiếp các tập staging; trường thiếu vẫn là thiếu.
- Contract batch duy nhất ở [contracts — hợp nhất revision](../contracts.md#hợp-nhất-revision-lịch-sử-plan-con-4); người yêu cầu đã xác nhận duyệt sau pha 1. Không coi review subagent là producer/consumer approval.
- Chỉ sửa ingestion của Thành trong lượt triển khai sau khi chốt; tích hợp Spark/lake của Linh vẫn theo BL-THANH-45, không tự đóng item hay sửa module của Linh. API/dashboard thuộc plan con 5.

## Nhật ký

- 2026-11-28 — Sửa vòng đời Parquet reader của `verify_publication` theo lỗi cleanup Windows phát hiện khi nạp API; chi tiết RED/GREEN và evidence tại [plan con 5](thanh-api-dashboard-lich-su.md). Không đổi output/schema/contract batch hoặc trạng thái DONE của plan này.

- 2026-11-27 — Tạo plan theo lộ trình được duyệt; chưa bắt đầu.
- 2026-11-27 — Khảo sát contract, ownership và các schema snapshot/bridge/LIVE export: input hiện không có visibility ledger/tombstone theo revision. BL-THANH-48 còn PROPOSED; plan tổng yêu cầu chốt xử lý ẩn/xóa trước khi đếm/công bố. Đã ghi dự thảo tại contracts để review; chưa triển khai code, chạy batch hoặc thay runtime. Chưa commit/PR.
- 2026-11-27 — Review độc lập pha 1 (Poincare, read-only) tìm 1 Important: LIVE index bỏ observation xung đột nhưng bundle vẫn qua integrity. Đã đối chiếu code và sửa dự thảo: thiếu/nonzero `counts.conflicting` phải chặn batch đếm/publication, không bỏ input âm thầm. Đây là review kỹ thuật, không phải approval Thành/Linh/Nhân. Chưa commit/PR.
- 2026-11-27 — Người yêu cầu trả lời “duyệt nhé, cứ tiếp tục đi” cho câu hỏi xác nhận Thành/Linh/Nhân duyệt contract pha 1, gồm visibility và input-conflict gate; tiếp tục pha 2–4. Chọn một module batch ingestion dùng SQLite tạm để hợp khóa và Parquet bất biến để bàn giao; không thêm scheduler/service hoặc sửa module owner khác. Chưa commit/PR.
- 2026-11-27 — Pha 2: 11 test union RED→GREEN, giữ observation/provenance, cách ly conflict, áp correction mới nhất; Meitner review read-only PASS, không Critical/Important. Không diễn giải correction từ `badrevids` hoặc nguồn vắng khóa. Chưa commit/PR.
- 2026-11-27 — Pha 3: thêm batch ngày/tuần/tháng UTC và publication versioned. 9 test ban đầu RED→GREEN; sửa lỗi Windows đóng SQLite và fsync file. Hypatia review tìm Important: verifier chưa chặn revision_id trùng khi checksum bị cập nhật; thêm strict positive/increasing keys với hồi quy RED→GREEN. Chưa commit/PR.
- 2026-11-27 — Pha 4: kiểm retry sai version, timestamp evidence lỗi, file thừa, crash trước/sau rename và input đổi; các hồi quy RED→GREEN. Leibniz review tìm 2 Important về thiếu evidence intra-source conflict và correction cũ/public rồi bị hạn chế lại; thêm 7 case kiểm cả staged status/published counts, PASS. Bổ sung 3 case privacy provenance, sửa validation SHA/time metadata để chặn chuỗi tự do; suite chuyên biệt 41 passed. Review là tĩnh/read-only, không thay approval của nhóm. Chưa commit/PR.
- 2026-11-27 — Demo từ 3 bundle đóng băng và đối chiếu tập khóa/count độc lập: kết quả ở dưới; hash/size/mtime 6 file nguồn giữ nguyên. Retry đảo nguồn, lặp nguồn và đổi cách biểu diễn UTC vẫn trả cùng version, 4 output giữ hash/size/mtime, chỉ có 1 publication. Chưa commit/PR.
- 2026-11-27 — Hồi quy cuối: 251 passed, 8 skipped, 4 deselected; Ruff sạch. Health dashboard/API HTTP 200. Dừng sau plan con 4; không đổi runtime LIVE và chưa bắt đầu plan con 5. BL-THANH-45/48/51 vẫn mở, chỉ bổ sung ghi chú bàn giao.

## Kết quả

Hoàn tất batch ingestion trong [`history_merge.py`](../../ingestion/collector/app/history_merge.py), hướng dẫn/schema ở [collector README](../../ingestion/collector/README.md#hợp-nhất-revision-và-batch-có-phiên-bản). Không có service/scheduler mới; không dùng historical replay để né watermark, không sửa checkpoint/Kafka/Spark/Cassandra/API/dashboard.

Demo viwiki: scope `[2026-10-26T09:28:16Z,2026-11-26T13:31:00Z)`, T0 `2026-11-26T09:28:16Z`. Snapshot 13.432 + bridge 143.823 + LIVE index 544 = 157.799 observation, hợp thành **157.349 khóa đủ điều kiện**, 0 timestamp/page conflict; 450 observation vượt số khóa không bị cộng trùng. Đối chiếu độc lập tập khóa/count khớp. Không có corrections/coverage evidence bổ sung trong demo này; không suy visibility hiện tại hoặc giải thích 25 revision chênh lệch cũ bằng `badrevids`.

Publication: `E:\data\wikipulse\revision-batches\plan4-demo\d5a27d02a021c71d93f7f09ce1a3cab2994166e0e4fcdf278d7fb215818879f8\`, đúng 4 file, tổng **4.444.196 byte**, build+kiểm tra độc lập **15,23 giây** local. Retry cùng input (đảo/lặp nguồn, múi giờ tương đương) + verify **10,73 giây**, cùng version và giữ nguyên output/source. Đây là số đo một lần, không phải benchmark/SLA.

Coverage tất cả vẫn **unverified**, không phải toàn bộ revision thực tế hoặc mọi SSE event. Batch đã có tổng theo kỳ, **chưa hiển thị trên dashboard**; chọn phiên bản phục vụ, correction bản cũ, API/hiển thị thuộc plan con 5 và ownership tương ứng. Chưa nghiệm thu 3/6/12 tháng hoặc enwiki. LIVE vẫn chạy, dashboard/API trả HTTP 200; không restart/rebuild dịch vụ.

Lệnh tái hiện từ repo (cần dependencies history theo README; đọc source riêng ở E:):

```powershell
$src = 'E:\data\wikipulse\history-parquet\pilot-1month'
$out = 'E:\data\wikipulse\revision-batches\plan4-demo'
.\.venv\Scripts\python.exe -m ingestion.collector.app.history_merge build --bundle "$src\viwiki-snapshot-v4.parquet" --bundle "$src\viwiki-bridge-v4.parquet" --bundle "$src\viwiki-live-window-v1.parquet" --output-root $out --wiki viwiki --start 2026-10-26T09:28:16Z --end 2026-11-26T13:31:00Z --t0 2026-11-26T09:28:16Z
.\.venv\Scripts\python.exe -m ingestion.collector.app.history_merge verify "$out\d5a27d02a021c71d93f7f09ce1a3cab2994166e0e4fcdf278d7fb215818879f8"
$testTemp = Join-Path $env:TEMP ('wp4-' + [guid]::NewGuid().ToString('N').Substring(0,8))
.\.venv\Scripts\python.exe -m pytest ingestion/collector/tests ingestion/tests replay/tests -q -m 'not integration' --ignore=ingestion/collector/tests/test_recording_spark.py -p no:cacheprovider --basetemp $testTemp
.\.venv\Scripts\python.exe -m ruff check ingestion/collector/app/history_merge.py ingestion/collector/tests/test_history_merge.py
```

Output build/verify: `keys=157349, observations=157799, revision_count=157349, status_counts={eligible:157349}, coverage=unverified`; suite **251 passed, 8 skipped, 4 deselected in 9.71s**, Ruff `All checks passed!`. 8 skip cần POSIX Bash, integration không chạy; bỏ bài cần PySpark vì host không có. Đây không phải test Spark/Kafka integration. Evidence review và hồi quy gồm overlap liên/ nội nguồn, metadata riêng tư, ẩn/xóa/inaccessible, public cũ/mới, biên kỳ UTC, retry sai version/corruption, crash và nguồn đổi. Chưa commit/push/PR.
