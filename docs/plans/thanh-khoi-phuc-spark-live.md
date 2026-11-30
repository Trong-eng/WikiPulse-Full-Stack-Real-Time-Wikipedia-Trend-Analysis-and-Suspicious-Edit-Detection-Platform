Trạng thái: DONE · Owner: Thành · Reviewer: Final-Checker · Liên quan: BL-THANH-28, plan tổng final-checker-lich-su-revision

## Mục tiêu

Chẩn đoán và khôi phục Spark LIVE an toàn từ checkpoint khi các offset còn khả dụng; xác minh backlog và báo giới hạn coverage.

## Phạm vi / Không làm

Không dừng collector/Kafka, không xóa checkpoint/volume, không thay đổi dữ liệu lịch sử hoặc khẳng định đầy đủ từ counters. Giữ nguyên thay đổi chưa commit.

## Các bước

- [x] Pha 1: khảo sát chỉ đọc log, image, cấu hình, checkpoint và offset từng partition; subagent review PASS (Pascal).
- [x] Pha 2: khoanh vùng lỗi, kiểm tra tương thích checkpoint và phương án khôi phục, thử môi trường riêng; subagent review PASS (Mill); nguyên nhân sâu theo BL-THANH-49.
- [x] Pha 3: khôi phục có kiểm soát, giám sát tiến độ/độ trễ và đối soát trước/sau; subagent review PASS (Maxwell).
- [x] Pha 4: evidence, dashboard LIVE với dữ liệu thật, báo cáo và dừng; subagent review PASS (Godel); không chuyển plan con 2 tự động.

## Quyết định

- Nếu offset thiếu, checkpoint không tương thích hoặc chưa chứng minh an toàn, giữ nguyên trạng và báo điều kiện còn thiếu; không tự bỏ qua data loss.
- Review Pha 2 chấp thuận restart cùng container/config sau baseline kiểm tra; chưa kết luận đã sửa nguyên nhân timeout. Chỉ cân nhắc tăng riêng throttle khi đo thấy cần; không hứa late-data bất biến theo ranh giới batch. Giới hạn chẩn đoán được ghi tại BL-THANH-49, không mở rộng scope sang sửa code processing.
- Không reset watermark để bù backlog: probe cho thấy checkpoint đã có watermark `08:45:28.373Z` trong khi một số input cũ còn ở `07:05–07:10Z`. Late drops theo contract hiện tại không được diễn giải là coverage đầy đủ; đối soát/tính lại thuộc các plan sau.

## Nhật ký

- 2026-11-27 — Godel review độc lập Pha 4 PASS; đóng duy nhất plan con 1, giữ dashboard Overview enwiki đang mở và tự cập nhật. Mốc cuối `13:24:53Z` (20:24:53 Việt Nam): 9 query/ID hợp lệ, fixed-target backlog 0, Silver lag head 56 offset, event max `13:24:40Z`. Chỉ check plan con 1 trong plan tổng; dừng trước plan con 2, chưa commit/push.
- 2026-11-27 — Maxwell review độc lập Pha 3 PASS sau hai mốc đủ 9 query/ID, offset bắt kịp, native sink/foreachBatch/API đối soát; chỉ chấp nhận phục hồi runtime, không kết luận coverage hoặc đã sửa timeout triệt để. Đã kiểm tra trực tiếp dashboard Overview hai wiki và System Status; chờ review Pha 4 rồi dừng.
- 2026-11-27 — Tạo lại duy nhất service Spark lúc `13:05:50.600Z` bằng `docker compose -p wikipulse-history-live -f E:/data/wikipulse/recovery/history-live-20261127T123913Z/spark-recovery-compose.json up -d --no-deps --no-build spark`; kiểm tra inspect trước/sau chỉ khác env throttle `1000→50000`, cùng image/mount/command/network. Collector/Kafka/Cassandra giữ nguyên container. Đang quét metadata trước khi publish đủ 9 query; health chưa đạt lúc startup không coi là nghiệm thu thất bại hay thành công.
- 2026-11-27 — Baseline sau restart lúc `12:57:37Z` và `12:57:57Z`: cả 9 query active, ID giữ nguyên; Silver commit `7807→7809`, backlog tới mốc cố định `600902→598905`. Chọn tăng riêng throttle `1000→50000` để demo sớm, giữ image/env còn lại/network/mount/schema/watermark/sink. Cấu hình riêng và inspect gốc lưu ngoài repo trên E:, không build từ working tree.
- 2026-11-27 — Probe 50.000 lần đầu không hợp lệ: checkpoint backup cũ ghép native sink metadata LIVE đã tiến làm Spark bỏ qua output. Đã sửa duy nhất script thử nghiệm riêng dùng sink `/tmp` rỗng; chạy lại PASS: pending batch `998/3237 ms`, batch kế `49999/1998 ms`, late drops `5305`. Không sửa metadata production; probe này chỉ đo Silver, không benchmark cả 9 query.
- 2026-11-27 — Mill review Pha 2 PASS cho restart nguyên trạng. Chạy `docker start wikipulse-history-live-spark-1`; API demo `18080` và dashboard `8501` tách container, cùng network/Cassandra LIVE, source repo chỉ đọc. Bắt đầu đo query ID/commit/lag với mốc Kafka cố định `1138864/1076558/1183265`.
- 2026-11-27 — Tiếp tục theo yêu cầu demo sớm: ưu tiên phục hồi cùng image/config/checkpoint, không thêm code nếu không cần; review từng pha, kiểm tra dữ liệu thật trên dashboard nếu phù hợp, hoàn tất plan con 1 rồi dừng. Chưa thay đổi contract hay triển khai các plan con sau.
- 2026-11-27 — Bắt đầu theo plan tổng; khảo sát Spark đang dừng, collector và Kafka tiếp tục hoạt động.
- 2026-11-27 — Khảo sát code/runtime, ghi evidence bên dưới; chỉ cập nhật plan này. Chưa restart, sửa code hay chạy lại test; giữ nguyên dữ liệu, checkpoint và thay đổi chưa commit. Chưa review độc lập nên không đánh hoàn tất Pha 1.

## Kết quả

Đã nghiệm thu phục hồi runtime và demo LIVE; cả 4 pha review PASS. Không thêm code production; giữ các giới hạn coverage/late-data/timeout bên dưới. Đã dừng trước plan con 2.

### Phục hồi và demo ngày 27/11/2026 (giờ UTC)

- Hai mốc `13:12:01Z` và `13:14:57Z`: 9/9 query active, 9 query ID khớp manifest gốc; mọi commit tiến. `activity_cassandra 7775→7793`, `trends_provisional_parquet 7775→7793`; cả hai đã xử lý input thực `35→46` ở các batch được lấy mẫu.
- Cả Bronze raw/invalid và Silver vượt mốc Kafka cố định `1138864/1076558/1183265`; lag tới Kafka head ở hai mẫu `285→241` offset, không phải tuyên bố lag luôn bằng 0. Silver event max tiến `13:11:50Z→13:14:49Z`. Late drops bằng 0 tại các batch được lấy mẫu sau bắt kịp; không có tổng late drops của toàn lần khôi phục.
- Batch pipeline được lấy mẫu khoảng `2,4–12 giây`; Spark khoảng `1,77 GiB RAM`, CPU khoảng `89%` tại phép đo sau bắt kịp. Chưa khẳng định ngưỡng tải tối đa hay phục hồi triệt để nguyên nhân timeout.
- API demo `http://localhost:18080`, dashboard `http://localhost:8501`; cùng run `history-live`, mode `LIVE`, Cassandra nguồn thật. API cả enwiki/viwiki đã trả activity `[13:11Z,13:12Z)` lúc `13:11Z`; Overview đã kiểm tra trực tiếp biểu đồ cả hai wiki. System Status hiển thị API HTTP 200, Cassandra ready, Kafka chưa xác minh đúng giới hạn hiện tại của trang.
- Đối soát kết thúc `13:19:23Z`, bắt đầu `13:17:22Z` (các lượt đọc không đồng thời): 7 native sink có `commit <= sink batch <= offset`; provisional trends commit `7807` có `_SUCCESS`. API range 30 phút: enwiki `30` dòng/`7890` sự kiện, viwiki `28` dòng/`92` sự kiện; 2 phút thiếu là unknown, không phải 0. Latest window của cả hai wiki `[13:17Z,13:18Z)`, tuổi tối đa tại lúc kết thúc capture khoảng `143 giây`. Evidence chi tiết `recovery-final-verification.json` trong backup riêng.
- Spark/Kafka/Cassandra healthy, collector running; collector/Kafka/Cassandra giữ StartedAt từ ngày 26/11 và restart count 0. Spark mới restart count 0/OOM false; log từ `13:05:50Z` tới cuối capture không có dòng ERROR/TimeoutException. Đây chỉ là khoảng quan sát sau phục hồi, chưa chứng minh timeout không tái phát.
- Demo hiện tại gồm Overview và System Status. Analytics vẫn sink Parquet, Trending v2 vẫn tắt: không hứa dữ liệu Trending/Suspicious/Event detail qua Cassandra của run này. Không đổi sink/checkpoint hay dùng dữ liệu giả để làm đầy UI.
- Không sửa code production hoặc contract; chỉ điều chỉnh throttle runtime có kiểm chứng. Evidence riêng trên E:, không đưa raw username/IP/payload vào repo. Tái đo: `.\.venv\Scripts\python.exe E:/data/wikipulse/recovery/history-live-20261127T123913Z/verify-recovery.py`; script kiểm tra query ID, committed offsets, Kafka head và ghi `recovery-observations.jsonl`.
- Coverage lịch sử/late-data vẫn chưa được xác minh; không suy ra không mất/trùng từ offset hoặc health. BL-THANH-49 giữ nguyên để Linh điều tra timeout Kafka; các plan collector/coverage/recompute/API lịch sử chưa bắt đầu trong việc này.

### Kiểm tra phục hồi trước restart

- Probe hai batch với `MAX_OFFSETS_PER_TRIGGER=10000` (chỉ trong container riêng) → `7771: input=998, 2952 ms`; `7772: input=9999, 790 ms, droppedByWatermark=848`. Lake/backup vẫn chỉ đọc, không dùng Cassandra. Script tái hiện `E:/data/wikipulse/recovery/history-live-20261127T123913Z/probe-silver.py` (chạy trong cùng image/network/env, mount `/data` và `/backup` chỉ đọc); log `throttle-recovery-probe.log`. Chưa tăng throttle LIVE; đây không phải benchmark toàn pipeline.
- Pha 1 được reviewer độc lập Pascal đánh PASS; bổ sung image/batch/config theo nhận xét. Image LIVE và tag cùng `sha256:98d0f461d31321be49ce73d56a5b0fb8a1fd3433cc199951239712d49a7308c0`; restart container hiện hữu không dùng code mới ở working tree.
- Config hiện hữu: `RUN_ID=history-live`, `PIPELINE_MODE=LIVE`, `PIPELINE_VERSION=0.1.0`, allowlist `enwiki,viwiki`, Kafka `kafka:9092`, Cassandra `cassandra:9042/wikipulse`; sink `parquet`, Trending v2 tắt; watermark `10 minutes`, trigger `10 seconds`, max offsets `1000`; data `file:///data/wikipulse`, checkpoint `/data/checkpoints`, bind `E:/data/wikipulse/live-capture/lake:/data`. Giữ schema/scoring/image và các giá trị này khi restart lần đầu.
- Backup riêng: `E:/data/wikipulse/recovery/history-live-20261127T123913Z`, gồm `manifest.json`, 9 checkpoint và `progress-before.json`. So SHA-256 toàn bộ 7.487 file checkpoint nguồn/bản sao khớp khi Spark vẫn dừng. Đây không phải rollback toàn bộ sink; không tự khôi phục checkpoint cũ sau khi sink đã tiến.
- Batch `offsets/commits` trước restart: `activity_cassandra 7766/7766`, `activity_gold 7609/7609`, `bronze_invalid 7764/7763`, `bronze_raw 7766/7765`, `events_parquet 7522/7522`, `silver_events 7771/7770`, `suspicious_parquet 7516/7516`, `trends_gold 7594/7594`, `trends_provisional_parquet 7765/7765`. Đọc tên file số trong từng thư mục `offsets`, `commits`; nội dung `offsets/<batch>` dòng 3 là source position. Manifest giữ query ID, batch và hash để đối chiếu sau.
- Native sink `_spark_metadata`: batch giữa commit và offset của cả 7 query append; riêng Bronze raw đã có sink batch 7766 dù commit 7765, cần để Spark bỏ qua ghi lại batch này. Không xóa/đổi log sink.
- Kafka kiểm tra lại bằng lệnh offsets bên dưới: earliest `0/0/0`, latest `1138744/1076408/1183122`; cả ba source còn đủ offset từ commit. Broker không restart từ 2026-11-26; log WARN/ERROR quanh lỗi không chỉ ra nguyên nhân sâu. Lỗi timeout chưa tái hiện được, chưa kết luận nguyên nhân gốc.
- Thử container cùng image/network, lake và backup mount chỉ đọc; copy checkpoint Silver và `_spark_metadata` vào `/tmp`, dùng chính parse/normalize/dedup của image, chạy một trigger vào sink `/tmp`. Kết quả `RECOVERY_PROBE_PASS`: commit `7770 → 7771`, `998` input rows, query ID giữ nguyên, state đọc được, trigger `2877 ms`; không gọi writer Cassandra. Log riêng `silver-recovery-probe.log` trong backup; bản gốc vẫn khớp SHA-256 sau probe.
- `docker run --rm --memory 3g --network none --entrypoint python sha256:98d0f461d31321be49ce73d56a5b0fb8a1fd3433cc199951239712d49a7308c0 -m pytest processing/spark/tests/test_driver_contracts.py processing/spark/tests/test_transformations.py::test_duplicate_in_later_microbatch_and_restart_does_not_add_silver_row -q -p no:cacheprovider` → `9 passed in 6.94s`. Thử host gặp lỗi quyền/đường dẫn temp; dùng container đúng runtime, không sửa code để né lỗi môi trường.
- Cassandra LIVE trước phục hồi: enwiki/viwiki đều có activity mới nhất `[2026-11-27T07:03:00Z,07:04:00Z)`, counts `130/2`; chưa có activity hiện tại để demo Overview theo đồng hồ thực. Không đổi sink hay chế độ dữ liệu chỉ để làm đầy UI.

### Khảo sát trước phục hồi ngày 2026-11-27 (giờ Việt Nam, UTC+7)

- Luồng: collector/replay → Kafka → Spark → lake/Cassandra → API → dashboard. Cursor ACK của collector chỉ ở RAM; chưa có API history/coverage. LIVE dùng analytics sink Parquet, chưa có container API/dashboard riêng; stack nghiệm thu Trending đang chạy là môi trường khác.
- `docker inspect wikipulse-history-live-spark-1 --format '{{.State.Status}} exit={{.State.ExitCode}} oom={{.State.OOMKilled}} finished={{.State.FinishedAt}}'` → `exited exit=1 oom=false finished=2026-11-27T09:21:56.692837538Z` (16:21:56). Chỉ số OOM này không loại trừ mọi vấn đề bộ nhớ.
- `docker logs --since 2026-11-27T09:20:00Z --until 2026-11-27T09:22:00Z wikipulse-history-live-spark-1` → lúc 16:21:01: `Timeout of 60000ms expired before the position for partition wikipedia.recentchange.raw-0 could be determined`. Query `bronze_invalid` lỗi, supervisor kết thúc các query còn lại; chưa xác định nguyên nhân sâu của timeout.
- `Get-Item E:/data/wikipulse/live-capture/lake/progress.json | Select-Object LastWriteTimeUtc` → `2026-11-27T07:04:04Z` (14:04:04), cũ hơn giờ thoát; không suy ra Spark theo kịp LIVE tới lúc thoát.
- `docker exec wikipulse-history-live-kafka-1 /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic wikipedia.recentchange.raw --time -2` → earliest partition 0/1/2 đều `0`; cùng lệnh với `--time -1` lúc khảo sát trước → `1132001/1069210/1175683`. Checkpoint tại `E:/data/wikipulse/live-capture/lake/checkpoints/history-live`: committed end offsets của `bronze_raw=926158/872239/961450`, `bronze_invalid=926031/872101/961295`, `silver_events=926475/872568/961803`. Offset còn được giữ; snapshot không đồng thời, chưa chứng minh checkpoint tương thích hay phục hồi an toàn.
- Bridge: mở SQLite bằng `mode=ro`, bật `PRAGMA query_only=ON`; chạy `SELECT count(*) FROM revisions` và `SELECT wiki,start,end,complete,missing FROM run` trên `E:/data/wikipulse/recentchanges-bridge/{enwiki,viwiki}-20261101-20261126.sqlite` → enwiki `4784368`, viwiki `143823`, cả hai `complete=1, missing=0`, khoảng `[2026-11-01T00:00:00Z, 2026-11-26T09:33:16Z)`. Đã xong phân trang, chưa xác minh coverage; quan sát này mới hơn kết quả bridge trong plan tổng. Export enwiki hiện có vẫn mang tên `inprogress`.
- Nhận định tại lúc khảo sát: cần review Pha 1 và thử tương thích Pha 2 trước restart; kết quả các pha nằm ở phần trên. Chưa nghiệm thu lịch sử một tháng; chưa chuyển plan con 2.
