Trạng thái: DONE · Owner: Thành · Reviewer: Final-Checker · Liên quan: BL-THANH-46, BL-THANH-47, BL-THANH-52, plan tổng final-checker-lich-su-revision

## Mục tiêu

Phục vụ thống kê revision lịch sử, coverage và trạng thái recovery qua API/dashboard.

## Phạm vi / Không làm

Không biểu diễn revision là toàn bộ event SSE; không điền 0 cho dữ liệu thiếu.

## Các bước

- [x] Pha 1: contract API wiki/[start,end) UTC, ngày/tuần/tháng và coverage; review producer/consumer.
- [x] Pha 2: endpoint lịch sử/coverage/job có giới hạn và provenance; review.
- [x] Pha 3: dashboard khoảng thời gian, coverage/gap, trạng thái job; review.
- [x] Pha 4: test UTC/thiếu/lỗi và REPLAY demo trải ít nhất 24 giờ; mở xem, báo cáo và dừng.

## Quyết định

- Tuần bắt đầu thứ Hai UTC; completion job không chứng minh coverage.
- Người dùng đã duyệt BL-THANH-52 ngày 2026-11-28: [contract API/UI](../contracts.md#phục-vụ-revision-lịch-sử-plan-con-5) và quyền sửa API Nhân/dashboard Mạnh trong plan con 5. Review kỹ thuật độc lập kiểm chứng implementation, không thay phê duyệt người dùng.
- Phương án demo nhỏ: đọc publication đã pin theo wiki, dùng day counts để tổng hợp kỳ; không thêm Cassandra schema, scheduler, cache phân tán hoặc latest pointer. Chấp nhận truy vấn biên ngày UTC và biên publication; chưa hỗ trợ cắt tùy ý trong ngày.
- Registry cần reader riêng chỉ đọc: không khởi tạo `history_recovery.Registry` từ API vì constructor lấy writer lock, đổi journal mode và reset running thành queued. Job hiện tại tách khỏi coverage đóng băng của publication.
- Demo kế tiếp dùng API/dashboard local riêng, giữ nguyên LIVE đang chạy; fixture REPLAY ít nhất 24 giờ phải gắn nhãn rõ, không thay dữ liệu quan sát thật.

## Nhật ký

- 2026-11-28 — Chốt review độc lập: Gauss chấp nhận pha 2 sau khi kiểm 44 test history và cleanup Windows; Erdos chấp nhận pha 3 sau sửa trục giá trị nguyên; Nietzsche chấp nhận pha 4 và tái kiểm source cleanup. Không còn Critical/Important trong phạm vi review. QA CUA sau reload xác nhận REPLAY cột/trục 0–1–2/evidence đọc được; chuyển viwiki hiện 157.349, unverified và 32 cột, giữ tab demo 8502 mở. Chuẩn hóa bộ sinh OpenAPI dùng LF trên Windows, regression 4/4 PASS; không đổi JSON schema ngoài phần history đã duyệt. Hoàn thành plan con 5, dừng trước plan con 6; chưa commit/PR/push.

- 2026-11-28 — Review API hai Important đầu (đọc counts từ nguồn đang thay đổi; cap sau decode) đã tái hiện RED rồi sửa bằng snapshot riêng đúng 4 file/copy giới hạn bytes, schema/row metadata trước decode. Lỗi cleanup Windows tiếp theo tái hiện 3 RED bằng verifier thật, sửa đóng ParquetFile có context manager; history 44/44 GREEN. Full API 156 passed/14 deselected, dashboard 163 passed, ingestion/replay 251 passed/8 POSIX skipped/4 deselected; các suite chạy process riêng. Suite gộp 558 passed nhưng 9 lỗi fixture không dùng làm bằng chứng nghiệm thu.
- 2026-11-28 — Review độc lập pha 3 chấp nhận logic APIClient/AppTest; QA trực quan sửa cột/evidence/nhãn trục như nhật ký dưới. Review pha 4 chấp nhận 52 GET/137 assertion trên API demo, có timezone/DST/subrange/version/registry-limit. Chỉ reload hai tiến trình demo riêng; LIVE API 18080 và dashboard 8501 vẫn HTTP 200. Registry demo là fixture riêng, không suy là registry production; API demo cố ý không nối Cassandra, `/health` 503 không chặn history 200.

- 2026-11-28 — Review API tái kiểm chứng 41 test và chấp nhận snapshot/metadata cap; phát hiện Important mới: verifier giữ ParquetFile trong traceback khiến Windows WinError 32, không xóa được private snapshot khi checksum/schema/summary sai. Viết test thật ba nhánh lỗi trước; sửa context manager tại verifier ingestion thuộc Thành, ghi liên kết vào plan con 4; không bỏ qua lỗi cleanup.

- 2026-11-28 — QA trực quan phát hiện Vega tự chọn hướng ngang khi có x/x2: các cột thành vạch; evidence dạng object cũng hiện `[object Object]`. Bổ sung assertion RED trước khi sửa hướng cột và chuỗi JSON evidence. Suite gộp importlib có 9 lỗi thiếu fixture `server` của test cũ; chạy lại từng module bằng process riêng, không sửa test cũ để né lỗi collection/plugin.
- 2026-11-28 — QA lại xác nhận cột đã đứng, evidence đọc được; trục fixture số nhỏ còn nhãn nguyên bị lặp do tick phân số làm tròn. Thêm assertion RED và giới hạn tickCount theo số đếm lớn nhất (tối đa 5); không đổi số liệu hoặc contract.
- 2026-11-28 — Kiểm trực quan sau restart cho thấy tickCount chỉ là gợi ý nên vẫn sinh tick phân số ở domain 0–2. Thay bằng tối đa 5 giá trị trục nguyên tường minh khi số đếm nhỏ hơn 5 (RED assertion → GREEN); domain lớn giữ trục tự động. Không tăng thư viện hoặc thêm thành phần UI.

- 2026-11-28 — Pha 2: 16 test mới RED (endpoint chưa có), sau triển khai GREEN 16/16. Bổ sung adverse cases counts thiếu/trùng/âm/checksum, đổi nguồn giữa lúc nạp, cap trước full verify, privacy taint và SQLite WAL/budget/enum. `.venv\Scripts\python -m pytest api/tests -q -m 'not integration' --tb=short -p no:cacheprovider --basetemp <TEMP>`: 142 passed, 14 deselected, 1 warning dependency AnyIO/Starlette có sẵn. OpenAPI snapshot cập nhật bằng UPDATE_OPENAPI=1; Ruff các file API sửa PASS. Review API độc lập đang thực hiện. Health LIVE 8501/18080 vẫn HTTP 200; chưa restart dịch vụ.

- 2026-11-28 — Người dùng chốt “oke chốt, thực hiện đi”: duyệt BL-THANH-52/contract chi tiết và quyền sửa API/dashboard trong plan 5. Chuyển ACTIVE, pha 1 xong; triển khai API bằng TDD, dashboard độc lập song song rồi review từng pha. Không commit/push/branch, không thay LIVE, dừng trước plan 6.

- 2026-11-27 — Tạo plan theo lộ trình được duyệt; chưa bắt đầu.
- 2026-11-28 — Bắt đầu plan con 5 theo yêu cầu. Đối chiếu plan tổng/checkpoints/backlog, contract và README/API/dashboard, batch publication và recovery registry. BL-THANH-46/47 còn PROPOSED; endpoint và trang lịch sử chưa có. Viết dự thảo trực tiếp trong contracts để review; chưa sửa code/runtime/module owner khác. Chưa commit/PR.
- 2026-11-28 — Review độc lập pha 1 (James, chỉ đọc) không thấy Critical, có 2 Important về chi phí full verifier và evidence overlap. Sửa dự thảo: full verify một lần khi nạp với trần bytes/rows, giữ daily counts trong bộ nhớ; evidence là list chuẩn hóa/dedup/sort, chia theo mọi biên rồi mới gộp. Bổ sung whitelist enum job. Đây là sửa tài liệu, chưa có implementation để tuyên bố đã kiểm thử API; review không thay approval Thành/Nhân/Mạnh.
- 2026-11-28 — Probe chỉ đọc publication viwiki plan con 4: 32 daily rows, 157.349 eligible revision, 6 query × 3 period = 18 phép đối chiếu day-fold với scan revision khớp; coverage vẫn unverified. Demo này chưa chứng minh thuật toán chia evidence overlap. Không sửa publication, registry hoặc runtime.
- 2026-11-28 — Chuyển BLOCKED tại gate contract/ownership theo AGENTS.md: chờ BL-THANH-52 được duyệt cụ thể, không suy chấp thuận plan tổng thành duyệt endpoint/biên ngày/phạm vi sửa API/dashboard. API và dashboard health HTTP 200; không restart/rebuild. Chưa commit/PR.

## Kết quả

Hoàn thành plan con 5, cả bốn pha đã được review/kiểm chứng. Đã triển khai ba GET lịch sử/recovery và trang **Lịch sử revision**. Kiến trúc demo giữ nhỏ: publication pin theo wiki, full verify trên private snapshot khi khởi động, daily counts trong bộ nhớ, registry chỉ đọc; không thêm bảng Cassandra, scheduler, latest pointer hoặc cache phân tán. Dừng tại đây, chưa bắt đầu plan con 6.

Demo tại `http://127.0.0.1:8502`, API riêng `http://127.0.0.1:18081`; lựa chọn nguồn ở `E:\data\wikipulse\revision-batches\plan5-demo\api-selection.json`. `viwiki` dùng publication plan 4 phiên bản `d5a27d02a021c71d93f7f09ce1a3cab2994166e0e4fcdf278d7fb215818879f8`, 157.349 revision đủ điều kiện/32 ngày/5 tuần/2 tháng, luôn `unverified`. `enwiki` gắn nhãn REPLAY fixture: 4 revision trong 66 giờ, day `[1,2,0,1]`, week `[3,1]`, month `[1,3]`; registry có job `completed` nhưng coverage publication vẫn `gap`. Tổng các period là các cách nhóm cùng tập revision, không cộng với nhau. Nguồn quan sát, LIVE và registry hiện hữu không bị sửa.

Evidence kiểm thử (2026-11-28, ba process riêng; từ repo root):

```powershell
$testTemp = Join-Path $env:TEMP ('wp5-api-' + [guid]::NewGuid().ToString('N').Substring(0,8))
.venv\Scripts\python -m pytest api/tests -q -m 'not integration' -p no:cacheprovider --basetemp $testTemp
# 156 passed, 14 deselected; history gồm 44 test.
$testTemp = Join-Path $env:TEMP ('wp5-ui-' + [guid]::NewGuid().ToString('N').Substring(0,8))
.venv\Scripts\python -m pytest dashboard/tests -q -p no:cacheprovider --basetemp $testTemp
# 163 passed; history gồm 45 test.
$testTemp = Join-Path $env:TEMP ('wp5-ing-' + [guid]::NewGuid().ToString('N').Substring(0,8))
.venv\Scripts\python -m pytest ingestion/collector/tests ingestion/tests replay/tests -q -m 'not integration' --ignore=ingestion/collector/tests/test_recording_spark.py -p no:cacheprovider --basetemp $testTemp
# 251 passed, 8 POSIX skipped, 4 deselected; bài PySpark host tách riêng.
```

Tổng 570 passed, 8 skipped, 18 integration deselected; có warning deprecation từ dependency, không coi là evidence full E2E/Spark hay nghiệm thu 12 tháng. OpenAPI đã cập nhật snapshot; Ruff các file code/test sửa PASS. Kiểm HTTP cho cả hai wiki/ba kỳ xác nhận tổng, số buckets, coverage cùng version và registry riêng; health LIVE 18080/8501 và dashboard demo 8502 đều HTTP 200. Lệnh chạy/cấu hình/giới hạn ở [API README](../../api/README.md#revision-history-opt-in-local-demo) và [dashboard README](../../dashboard/README.md#lịch-sử-revision-plan-con-5).

Giới hạn còn lại: query theo biên ngày UTC hoặc biên publication; capacity demo không chứng nhận nguồn đầy đủ hay quy mô 12 tháng; cấu hình chung Settings/.env/Compose bàn giao BL-THANH-44; không đóng BL-THANH-46/47 thay Nhân/Mạnh; chưa commit/push.

Probe thiết kế trước triển khai (giữ để tái hiện; chỉ đọc, cần PyArrow và publication plan con 4 tại E:):

```powershell
@'
from collections import defaultdict
from datetime import datetime, timedelta
from pathlib import Path
import pyarrow.parquet as pq
from ingestion.collector.app.history_merge import verify_publication
publication = Path(r'E:\data\wikipulse\revision-batches\plan4-demo\d5a27d02a021c71d93f7f09ce1a3cab2994166e0e4fcdf278d7fb215818879f8')
report = verify_publication(publication, expected_version=publication.name)
days = [row for row in pq.read_table(publication/'counts.parquet').to_pylist() if row['period']=='day']
revisions = [row['event_time'] for row in pq.read_table(publication/'revisions.parquet',columns=['event_time','status']).to_pylist() if row['status']=='eligible']
queries = [('2026-10-26T09:28:16+00:00','2026-11-26T13:31:00+00:00'),('2026-11-02T00:00:00+00:00','2026-11-09T00:00:00+00:00'),('2026-10-31T00:00:00+00:00','2026-11-03T00:00:00+00:00'),('2026-11-01T00:00:00+00:00','2026-11-26T13:31:00+00:00'),('2026-10-26T09:28:16+00:00','2026-11-02T00:00:00+00:00'),('2026-11-01T07:00:00+07:00','2026-11-02T07:00:00+07:00')]
def bucket(stamp,period):
    midnight = stamp.replace(hour=0,minute=0,second=0,microsecond=0)
    if period=='month': return midnight.replace(day=1)
    return midnight-timedelta(days=midnight.weekday()) if period=='week' else midnight
for lower,upper in queries:
    lower,upper = datetime.fromisoformat(lower),datetime.fromisoformat(upper)
    for period in ('day','week','month'):
        aggregated,scanned = defaultdict(int),defaultdict(int)
        for row in days:
            if lower<row['interval_end'] and row['interval_start']<upper:
                assert lower<=row['interval_start'] and row['interval_end']<=upper
                aggregated[bucket(row['interval_start'],period)] += row['revision_count']
        for stamp in revisions:
            if lower<=stamp<upper: scanned[bucket(stamp,period)] += 1
        assert dict(aggregated)=={key:scanned.get(key,0) for key in aggregated}
        assert not (set(scanned)-set(aggregated))
print(len(days),len(revisions),len(queries)*3,report['coverage'],'PASS')
'@ | & .\.venv\Scripts\python.exe -
```

Expected: `32 157349 18 unverified PASS`. Probe chỉ kiểm tính phù hợp của thiết kế tổng hợp ngày cho các khoảng đã nêu, không phải evidence API/UI hoạt động hoặc nguồn đầy đủ.
