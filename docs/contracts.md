# Contracts v0.1 — bàn giao tuần 1

Các quy ước này là điểm nối cho 5 người. Thay đổi phải được bên phát và bên nhận review. Mọi timestamp là UTC; schema_version/pipeline_version hiện là 0.1.0.

## Kafka — Thành → Linh

Topics: `wikipedia.recentchange.raw`, `wikipedia.recentchange.dlq`, `wikipedia.pipeline.alerts`; một broker, replication factor 1, ba partitions cho raw. JSON payload Wikimedia được giữ nguyên và bổ sung `ingested_at` ISO UTC, `collector_version`. Key: `wiki:page_id`, fallback `wiki:title`. `PIPELINE_MODE=REPLAY` mặc định; collector LIVE yêu cầu mode `LIVE`, tiếp tục vị trí SSE đã được Kafka xác nhận khi reconnect trong cùng tiến trình. Không bật checkpoint thì restart vẫn bắt đầu từ stream hiện tại. Giới hạn delivery và lọc allowlist chờ nhóm chốt tại [backlog](backlog.md#cần-nhóm-quyết-định); chi tiết vận hành ở [collector README](../ingestion/collector/README.md).

Checkpoint collector tùy chọn (BL-THANH-50, người yêu cầu xác nhận Thành/Linh duyệt ngày 27/11/2026):
- `--checkpoint PATH` bật state SQLite local riêng, phiên bản 1; không đổi Kafka envelope, key, Silver hay API. State ràng buộc fingerprint URL nguồn, bootstrap Kafka, topic và RUN_ID; không dùng lại cho đích/run khác. Chỉ một writer, giao dịch nguyên tử với synchronous FULL trên filesystem local hỗ trợ khóa/fsync; không dùng filesystem mạng.
- Chỉ tiền tố ACK Kafka liên tiếp mới được lưu làm cursor opaque. Gộp ghi tối đa một lần/giây và ép ghi khi shutdown xác nhận thành công; crash giữa ACK và ghi có thể gây gửi lại. ACK ngoài thứ tự/lỗi không cho cursor vượt qua event chưa xác nhận. ID rỗng xóa vị trí resume; frame chỉ có ID cũng phải đi sau các ACK đang chờ trước nó. Không lưu payload vào state hoặc ghi cursor/payload vào log.
- Heartbeat mỗi 30 giây, kể cả khi stream im lặng hoặc đang backoff; lưu riêng thời điểm ACK và heartbeat. Nhật ký quan sát append-only ghi start/restart, kết nối/ngắt và shutdown cùng heartbeat trước đó. Đây là dấu mốc quan sát, không phải coverage registry; crash hoặc heartbeat trễ chỉ tạo khoảng chưa xác minh, không chứng minh thời điểm mất kết nối hay mọi gián đoạn.
- Restart dùng cursor đã lưu với `Last-Event-ID` nếu khác rỗng. State lỗi, phiên bản/identity không khớp, writer trùng hoặc lỗi ghi phải dừng khác 0; không tự bỏ state để đọc stream mới. Nguồn trả 4xx (trừ 408/429) thì dừng, giữ cursor để điều tra/bù riêng; không suy mọi 4xx là cursor hết hạn. 408/429, 5xx và transport tiếp tục retry có backoff. HTTP 200 không chứng minh nguồn đã tôn trọng cursor hoặc còn giữ đủ dữ liệu.
- Cursor/heartbeat không chứng minh đầy đủ, không mất hay không trùng; dữ liệu resume cũ có thể bị watermark downstream loại. Không thay watermark/checkpoint Spark hay rollout collector LIVE trong bài kiểm thử checkpoint.

Fixture JSONL nằm ở `tests/fixtures/recentchange.jsonl`. File chứa cả JSON lỗi có chủ đích. Replay giữ ID/event timestamp; tốc độ chỉ đổi nhịp gửi. Expected results ở `tests/fixtures/expected_activity.json`. Canary domain `canary` được giữ Bronze và bỏ trước business metrics.

## Silver — Linh → sink

Tên module: `processing.spark.wikipulse`. Chuẩn hóa dùng built-in Spark functions, không Python UDF. Schema tối thiểu: event_id string; event_time/ingested_at/processed_at timestamp; wiki/domain/page_title/event_type/user_hash string; page_id/revision_old/revision_new/length_old/length_new/byte_delta long nullable; namespace int nullable; is_anonymous/is_bot/is_minor boolean; kafka_topic string; kafka_partition int; kafka_offset long; pipeline_version string; event_date date; event_hour int. Không raw user/comment trong API hay Silver của scaffold.

ID ưu tiên meta.id; fallback SHA-256 JSON struct ổn định của wiki, page_id, page_title, revision_new, event_time, event_type, recentchange id. user_hash dùng SHA-256(salt + `|` + user); salt lấy từ config, không ghi log. Đây là pseudonymization, không cam kết anonymization. Bronze giữ raw payload để audit/replay.

Validation errors tối thiểu: INVALID_JSON, MISSING_EVENT_TIME, MISSING_WIKI, MISSING_PAGE. Invalid Parquet chứa raw_payload, error_code, Kafka metadata, detected_at. Tuần 1 quarantine bằng Parquet; DLQ topic được tạo nhưng sink Kafka DLQ dành Thành/Linh tuần 2.

## Activity — Linh → Nhân

Window 1 minute/event time; watermark 10 minutes. Output DataFrame được flatten: wiki string; window_start/window_end timestamp; event_count/edit_count/new_page_count/anonymous_edit_count/bot_edit_count long; updated_at timestamp. Counts absolute, không delta. Callback `write_activity_batch(batch_df, batch_id)` gọi `wikipulse_core.serving.CassandraActivityStore.upsert_activity(rows)`; rows là iterable dictionary theo schema trên. `ActivityRow` (shared/wikipulse_core/serving.py) validate wiki identifier, `window_end > window_start` và count nhất quán; row vi phạm làm batch fail thay vì ghi sai. Session Cassandra mở ở driver; không collect toàn dataset vào RAM; dùng toLocalIterator cho scaffold tải thấp.

CQL: `wiki_activity_by_window`, PRIMARY KEY ((wiki), window_start), clustering DESC. Một partition/wiki đủ cho activity MVP; TTL/retention dài hạn dành tuần 3. Query latest đọc row đầu; query window dùng đúng wiki/window_start. Trends/suspicious/event detail: xem mục Tuần 2; score không trong khóa.

## API — Nhân → Mạnh

- GET /health: readiness Cassandra; HTTP 503 khi dependency không sẵn sàng, có mode và implementation status.
- GET /api/v1/activity?wiki=enwiki&window=<ISO-UTC optional>&limit=20: wiki mặc định enwiki; limit 1–100. `window` là window_start, thiếu thì các cửa sổ mới nhất sẵn có, sắp xếp giảm dần.
- GET /api/v1/activity/range?wiki=enwiki&start=<ISO>&end=<ISO>: `start`, `end` bắt buộc có múi giờ, căn phút UTC, `0 < end - start ≤ 120 phút`; truy vấn theo wiki và `window_start` trong `[start,end)`, trả ActivityEnvelope như activity, thứ tự mới nhất trước. Không tự sinh dòng 0 cho phút thiếu. Dòng sai wiki, sai phạm vi, trùng phút, không căn phút, không dài một phút hoặc quá 120 dòng làm request lỗi 503, không cắt cụt. Khoảng không hợp lệ trả 422; dữ liệu Cassandra vẫn tạm tính và có dòng không chứng minh coverage nguồn đầy đủ.
- GET /api/v1/trends; GET /api/v1/suspicious-edits; GET /api/v1/events/{event_id}: tuần 1 trả HTTP 501 `NOT_IMPLEMENTED`; từ W2-NHAN-01 trả dữ liệu Cassandra theo mục Tuần 2, không còn endpoint nào trả 501.

Envelope activity: `{data: ActivityRow[], generated_at: ISO-UTC, source: "cassandra", pipeline_mode: "REPLAY"|"LIVE", provisional: true}`. ActivityRow có 9 trường như output Spark. Dữ liệu trống HTTP 200 data []; timestamp serialization có UTC timezone. Cassandra lỗi khi query: HTTP 503 `{detail: {code: "DEPENDENCY_UNAVAILABLE", message, source: "cassandra"}}` (có trong OpenAPI). Query sai (limit, wiki ngoài allowlist, window thiếu timezone): HTTP 422 `INVALID_QUERY`. Từ W2-NHAN-01 mọi lỗi theo [định dạng chung](#định-dạng-lỗi--nhân--mạnh); `/health` có `implementation_status: "activity_trends_suspicious_events"`. API không giả kết quả và không seed serving vào đường demo.

## Lưu trữ, health và command

`DATA_BASE_PATH` là URI file hoặc hdfs; default `file:///data/wikipulse`; subfolder theo `RUN_ID`. `SPARK_CHECKPOINT_PATH` default `/data/checkpoints`, cũng theo RUN_ID và query. Bronze/Silver partition event_date/event_hour; Gold metric_date/metric_hour/wiki. API/dashboard health phản ánh Cassandra/API thật; trạng thái Kafka configured không được diễn giải thành Kafka reachable.

`make smoke` chạy trong Compose project riêng có RUN_ID và volumes riêng, kiểm tra API counts, raw/invalid/Silver/Gold Parquet và UI HTTP health; không xóa data/checkpoints của dev stack. Test thời gian lịch sử chọn cửa sổ cụ thể thay vì wall clock. Gold finalized xuất hiện khi event-time tiến watermark; fixture gửi theo phase và đợi downstream nhận phase trước khi tiến quá 10 phút.

## Tuần 2 — trends, suspicious edits, event detail (v0.2)

### Trending v2 — thống kê theo trang và thời lượng

Linh (producer), Nhân (sink/API), Mạnh (dashboard): đây là contract bổ sung, không đổi API v1 hay schema Silver. Cửa sổ 5 phút dùng bảng legacy; cửa sổ 15/30/60 phút trượt một phút, tính `edit_count`, `approx_count_distinct(user_hash)` và `abs_byte_delta` trực tiếp trên edit, rồi dùng trọng số/ngưỡng hiện hành. Producer gửi `upsert_trends_v2` các trường của TrendRow cùng `duration_minutes`; khóa `((wiki,duration_minutes,window_start),page_key)`, index theo `(wiki,duration_minutes)`. `upsert_page_activity` nhận `wiki,page_key,window_start,window_end,edit_count,updated_at`, bucket một phút có chỉnh sửa; sink tính `event_day` UTC và ghi `((wiki,page_key,event_day),window_start)`. TTL phút 86400 giây kể từ lần ghi hoặc upsert, không phải từ event time. Không bổ sung trường người sửa thô hoặc comment; `page_title` và `page_key` dự phòng có thể chứa tên người dùng/IP trong tiêu đề trang và được phép trả cho ứng dụng nội bộ theo yêu cầu. Không suy coverage hoặc zero từ một bucket vắng. Checkpoint mới có thể đọc lại file Silver sẵn có; không mặc định lịch sử đầy đủ.

- `GET /api/v2/trends?wiki=enwiki&duration_minutes=5&window_start=<ISO optional>&namespace=<int optional>&limit=20`: thời lượng 5/15/30/60. Nếu bỏ window, LIVE chọn cửa sổ kết thúc ở đầu phút UTC hiện tại; REPLAY lấy cuối cửa sổ activity mới nhất, rồi trừ thời lượng. Nếu không có mốc REPLAY hoặc cửa sổ chính xác thì trả rỗng, không tự chuyển cửa sổ; nếu truyền window chỉ truy vấn đúng cửa sổ. Lọc namespace sau khi đọc toàn partition và trước khi sắp xếp/lấy Top-N. Trần 5.000 dòng, vượt trần trả `CAPACITY_EXCEEDED`; xếp hạng `trend_score` giảm, `edit_count` giảm, `page_key` tăng. Envelope `data`, `window_start`, `window_end`, `duration_minutes`, `namespace`, `generated_at`, `source`, `pipeline_mode`, `provisional`. Index có cửa sổ nhưng namespace không khớp thì `data=[]` vẫn giữ cửa sổ; index không có cửa sổ thì cả hai mốc null; index có nhưng partition không có dòng trả lỗi. Kết quả provisional, không bảo đảm snapshot nguyên tử hay nguồn đầy đủ.
- `GET /api/v2/trends/page-activity?wiki=enwiki&page_key=<key repeated>&start=<ISO>&end=<ISO>`: 1–5 page key khác nhau, khoảng UTC `[start,end)` căn phút, dài tối đa 60 phút; tối đa hai partition ngày cho mỗi trang. Envelope `data`, `start`, `end`, `generated_at`, `source`, `pipeline_mode`, `provisional`; `data` chỉ chứa dòng đã quan sát. Phút vắng là unknown/null tại consumer, không phải 0 hoặc kết luận ngoài Top-N. Không có dữ liệu trả danh sách rỗng. Query sai HTTP 422; Cassandra lỗi HTTP 503.

Thống nhất giữa Linh (producer Spark), Nhân (Cassandra/API) và Mạnh (dashboard) trên PR #3. Ràng buộc giữ từ v0.1 và `plans.md`: upsert tổng tuyệt đối theo khóa ổn định; score không trong khóa; không `ALLOW FILTERING`; top-N đọc đủ partition rồi sort, cap 5.000 dòng, vượt cap báo lỗi, không cắt bớt ranking; `limit` 1–100; không bổ sung trường người sửa thô hoặc comment. Tiêu đề trang và khóa dự phòng có thể chứa tên người dùng/IP.

### Quy ước chung — Linh

- `page_key`: `page_id` dạng chuỗi, thiếu thì `title:<page_title>`. Dùng cùng quy tắc cho cả ba đầu ra.
- Silver thêm `is_revert` boolean, không null (mặc định false). Suy ra ở bước chuẩn hóa từ các mẫu comment đã chốt, có fixture kiểm thử; không giả định nguồn luôn có tags; Silver/API/log không chứa comment. Ý nghĩa: edit này có dấu hiệu là một lần hoàn tác. Cờ không chứng minh edit là phá hoại, cũng không có nghĩa edit đã bị người khác hoàn tác.
- Ẩn danh gồm cả temporary account (`is_anonymous=true`), phụ thuộc BL-THANH-19. Event thiếu/null user thì `user_hash=null`, không gộp thành một editor giả (BL-THANH-21).
- Trends và risk cần hai item trên xong trước khi nghiệm thu scoring.

Chi tiết producer W2-LINH-01:

- Temporary account khớp `^~[0-9]{4}-[0-9]+-[0-9]+$` được tính anonymous kể cả khi `anon=false`. User thiếu/null/rỗng/toàn khoảng trắng có hash null; user khác giữ nguyên chuỗi khi hash.
- `is_revert` chỉ áp dụng `type=edit`: comment bắt đầu (bỏ khoảng trắng đầu, không phân biệt hoa thường) bằng `Revert`, `Reverted`, `Reverting`, `Undid revision`, `Undo revision`, `Rollback`, `Rolled back`, với ranh giới từ. Đây là heuristic tiếng Anh có fixture; không dò một từ nằm bất kỳ trong câu và không cam kết nhận diện mọi ngôn ngữ. Chỉ giữ boolean, không lưu comment trong Silver/output business.
- Canary domain `canary` được nhận diện trước validation trường business: giữ Bronze, loại khỏi Silver/activity và không đếm như invalid vì thiếu wiki/title.
- `LARGE_DELETION` áp dụng khi `byte_delta <= -large_deletion_bytes` (bao gồm ngưỡng); null không kích hoạt. Các rule chỉ tính edit; event khác có score 0/reasons rỗng.
- Với cùng page_key trong cửa sổ trends, metadata lấy từ event lớn nhất theo `(event_time, event_id, page_title, namespace)` để retry/arrival order không tách thành nhiều hàng logic.

### Trends — Linh → Nhân

Cửa sổ 5 phút trượt 1 phút theo event time, watermark 10 phút, Update qua `foreachBatch` như activity. Chỉ tính event `type=edit`, gồm cả bot. Một dòng cho mỗi `(wiki, window_start, page_key)`:

| Trường | Kiểu | Ghi chú |
|---|---|---|
| wiki, page_key, page_title | string | |
| window_start, window_end | timestamp UTC | window_end = window_start + 5 phút |
| namespace | int nullable | |
| edit_count | long | |
| unique_editors | long | `approx_count_distinct(user_hash)`, bỏ qua null |
| abs_byte_delta | long | tổng `abs(byte_delta)`, bỏ qua null; 0 nếu cả nhóm không có giá trị |
| trend_score | double 0–1 | Spark tính: Σ weight × min(giá trị / cap, 1), weights/caps trong `config/scoring.yaml` |
| updated_at | timestamp UTC | |

Cassandra và Gold dùng cùng công thức. Cassandra là kết quả tạm tính, Gold là kết quả chốt; khi cửa sổ còn mở hai bên không bắt buộc bằng nhau.

```sql
CREATE TABLE page_trends_by_window (
    wiki text, window_start timestamp, page_key text,
    window_end timestamp, page_title text, namespace int,
    edit_count bigint, unique_editors bigint, abs_byte_delta bigint,
    trend_score double, updated_at timestamp,
    PRIMARY KEY ((wiki, window_start), page_key)
);
-- Chỉ mục cửa sổ có dữ liệu, để tìm cửa sổ mới nhất mà không quét bảng.
CREATE TABLE trend_windows_by_wiki (
    wiki text, window_start timestamp, updated_at timestamp,
    PRIMARY KEY ((wiki), window_start)
) WITH CLUSTERING ORDER BY (window_start DESC);
```

Sink ghi `page_trends_by_window` trước rồi upsert `trend_windows_by_wiki`; retry ghi lại cùng giá trị. Ước tính enwiki LIVE dưới 1.000 trang/5 phút, dưới cap.

### Suspicious edits — Linh → Nhân

Một dòng cho mỗi edit có `risk_score > 0`, gồm cả bot. `bucket_start = date_trunc('minute', event_time)`.

| Trường | Kiểu | Ghi chú |
|---|---|---|
| wiki, event_id, page_key, page_title | string | |
| bucket_start, event_time, updated_at | timestamp UTC | |
| revision_new, byte_delta | long nullable | |
| is_anonymous, is_bot | boolean | giữ nguyên để dashboard lọc |
| risk_score | int 0–100 | Σ weight của các lý do, chặn ở `max_score` |
| risk_reasons | array<string> | tập con của `LARGE_DELETION`, `REVERT_PATTERN`, `ANONYMOUS_EDIT` |

`ANONYMOUS_EDIT` chỉ cộng khi `is_anonymous=true` và `is_bot=false`. Bot vẫn có thể nhận `LARGE_DELETION`, `REVERT_PATTERN`. `REVERT_PATTERN` dựa trên `is_revert`.

```sql
CREATE TABLE suspicious_edits_by_bucket (
    wiki text, bucket_start timestamp, event_id text,
    event_time timestamp, page_key text, page_title text,
    revision_new bigint, byte_delta bigint, is_anonymous boolean, is_bot boolean,
    risk_score int, risk_reasons set<text>, updated_at timestamp,
    PRIMARY KEY ((wiki, bucket_start), event_id)
);
CREATE TABLE suspicious_buckets_by_wiki (
    wiki text, bucket_start timestamp, updated_at timestamp,
    PRIMARY KEY ((wiki), bucket_start)
) WITH CLUSTERING ORDER BY (bucket_start DESC);
```

### Event detail — Linh → Nhân

Ghi mọi event Silver (append qua `foreachBatch`). Event không kích hoạt rule nào có `risk_score=0`, `risk_reasons=[]`. Không có raw user, IP, comment.

```sql
CREATE TABLE events_by_id (
    event_id text PRIMARY KEY,
    wiki text, event_time timestamp, page_key text, page_title text, namespace int,
    event_type text, revision_old bigint, revision_new bigint,
    length_old bigint, length_new bigint, byte_delta bigint,
    is_anonymous boolean, is_bot boolean, is_minor boolean,
    risk_score int, risk_reasons set<text>, pipeline_version text, processed_at timestamp
) WITH default_time_to_live = 604800;
```

TTL chốt 7 ngày (`WITH default_time_to_live = 604800`, W3-NHAN-01): đo trên Cassandra 4.1.8 được 145 byte/dòng sau nén; allowlist enwiki+viwiki khoảng 2,3 event/s ≈ 200.000 dòng/ngày ≈ 29 MB/ngày, tức khoảng 200 MB khi đầy 7 ngày. Bronze/Silver vẫn giữ lịch sử đầy đủ; quá 7 ngày, event detail trả 404. Các bảng trends/suspicious chưa đặt TTL vì đọc theo cửa sổ gần nhất; xem [W3-NHAN-01](plans/W3-NHAN-01.md).

### Bàn giao producer cho sink — W2-LINH-01

`AnalyticsBatchWriter` trong `processing/spark/wikipulse/sinks.py` nhận store có ba method `upsert_trends(rows)`, `upsert_suspicious_edits(rows)`, `upsert_events(rows)`. `rows` là iterator dictionary đúng các schema trên, timestamps UTC; không collect toàn batch; exception được truyền ra để checkpoint retry. Callback tương ứng là `write_trends_batch`, `write_suspicious_batch`, `write_events_batch`, đều nhận `(batch_df, batch_id)`. Nhân sở hữu implementation database, khóa upsert và thứ tự ghi chỉ mục; kiểm thử producer dùng capturing store, không coi đó là bằng chứng Cassandra W2 đã hoạt động.

Trong lúc store W2 chưa triển khai, producer mặc định ghi output Parquet cùng schema. Provisional trends lưu changelog tổng tuyệt đối theo batch_id; đọc bản có batch_id lớn nhất cho từng `(wiki, window_start, page_key)`, không cộng các batch. Gold trends dùng native append sau watermark. Hướng dẫn mode, path và checkpoint ở `processing/README.md`. Khi chọn Cassandra, thiếu bất kỳ method nào là lỗi startup; không tự fallback hoặc bỏ output.

### API — Nhân → Mạnh

- `GET /api/v1/trends?wiki=enwiki&window=<ISO có múi giờ, tùy chọn>&limit=20`: thiếu `window` thì lấy cửa sổ mới nhất trong `trend_windows_by_wiki`. Đọc cả partition, sort `trend_score` giảm dần, hòa thì `edit_count` giảm dần rồi `page_key` tăng dần. Envelope `{data: TrendRow[], window_start, window_end, generated_at, source: "cassandra", pipeline_mode, provisional: true}`; TrendRow gồm các trường của bảng Trends trừ `updated_at`. Không có dữ liệu: 200, `data: []`, `window_start` và `window_end` đều null. Cửa sổ mới nhất luôn chưa đủ 5 phút dữ liệu và còn tăng.
- `GET /api/v1/suspicious-edits?wiki=enwiki&window=<tùy chọn>&minutes=5&min_score=0&limit=20&include_bots=true&risk_reason=<tùy chọn>`: đọc `minutes` bucket gần nhất (mặc định 5, tối đa 15) kể từ `window` hoặc bucket mới nhất; tổng số dòng đọc tính vào cap 5.000 trước lọc. `include_bots=false` loại bot; `risk_reason` lọc một trong `LARGE_DELETION`, `REVERT_PATTERN`, `ANONYMOUS_EDIT`. Hai tham số mặc định giữ hành vi cũ, giá trị sai trả 422. Lọc theo điểm/bot/tín hiệu trước sort `risk_score` giảm dần rồi `event_time` giảm dần và trước `limit`. Envelope `{data: SuspiciousEdit[], generated_at, source, pipeline_mode, provisional: true, disclaimer: "Điểm dùng để ưu tiên xem xét, không kết luận phá hoại."}`; SuspiciousEdit gồm đủ các trường của bảng Suspicious, `risk_reasons` là list string. Không trả `user_hash`. Không có dữ liệu: 200, `data: []`.
- `GET /api/v1/events/{event_id}`: 200 `{data: EventDetail, generated_at, source, pipeline_mode}`; EventDetail là các cột của `events_by_id`. Không có: 404 `EVENT_NOT_FOUND`.

### Định dạng lỗi — Nhân → Mạnh

Mọi lỗi dùng `{"detail": {"code": "...", "message": "...", ...}}`; `code` và `message` luôn có, trường khác tùy mã. API override handler `RequestValidationError` của FastAPI để lỗi validate cũng theo dạng này thay vì list mặc định.

| HTTP | code | Khi nào | Trường thêm |
|---|---|---|---|
| 422 | `INVALID_QUERY` | Tham số sai | `fields`: list `{name, message}` |
| 404 | `EVENT_NOT_FOUND` | Không có event_id | |
| 503 | `DEPENDENCY_UNAVAILABLE` | Cassandra lỗi | `source` (đã có ở v0.1) |
| 503 | `CAPACITY_EXCEEDED` | Partition vượt cap 5.000 dòng | |
| 501 | `NOT_IMPLEMENTED` | Dành cho endpoint chưa làm; từ W2-NHAN-01 không endpoint nào dùng | `feature`, `role`, `owner` |

Thứ tự hòa của suspicious edits: cùng `risk_score` và `event_time` thì `event_id` tăng dần, để hai lần gọi trả cùng thứ tự. `window` của suspicious edits được làm tròn xuống phút; các bucket đọc là `(window − minutes, window]`.

## Hợp nhất revision lịch sử (plan con 4)

Người yêu cầu xác nhận duyệt thay Thành/Linh/Nhân ngày 27/11/2026 sau khi xem đề xuất và câu hỏi xác nhận ở pha 1. Phạm vi duyệt là batch ingestion độc lập dưới đây; Mạnh review cách diễn giải kỳ/coverage trước plan con 5. BL-THANH-48 vẫn giữ phần quyết định cập nhật/xóa Bronze và serving LIVE cho Linh/Nhân; không thay Kafka, Silver, watermark hay API LIVE.

1. **Đầu vào đóng băng, khóa riêng.** Chỉ nhận bundle snapshot/bridge/LIVE index đã qua `history_verify_bundle`; lưu danh sách manifest, SHA-256, snapshot, khoảng UTC `[start,end)` và T0 cố định. Khóa duy nhất `(wiki,revision_id)`; hợp tập khóa trước khi đếm. Kiểm tra integrity không xác nhận coverage, visibility hiện tại hoặc đầy đủ nguồn. Bundle đổi trong khi đọc phải hủy lượt chạy. LIVE index hiện giữ dòng đầu khi gặp xung đột, chỉ tăng counter và không giữ evidence theo khóa; vì vậy input dùng đếm phải có `counts.conflicting` hợp lệ bằng 0. Thiếu counter hoặc lớn hơn 0 phải dừng batch/publication, không âm thầm bỏ bundle rồi xuất số đếm. Muốn dùng lại cần dựng input có evidence xung đột theo khóa và policy được review; verification integrity hiện tại không thay điều kiện đủ để đếm này.
2. **Provenance và trường thiếu.** Giữ các observation riêng theo nguồn/export cùng time basis; không chọn nguồn theo thứ tự đọc hay mặc định snapshot thắng LIVE. Không thêm user/IP/title/comment. `page_id` thiếu vẫn nullable trong observation; không tái dựng event, editor, risk, trend hoặc chỉ số LIVE từ revision index.
3. **Trùng và xung đột.** Cùng khóa, revision timestamp và các `page_id` khác null nhất quán thì chỉ đếm khóa một lần; một giá trị null không tự là xung đột và không bị ghi đè trong observation. Timestamp khác nhau hoặc nhiều `page_id` khác null khác nhau: cách ly toàn khóa, ghi lý do và provenance, không đếm cho đến khi có correction được review. Observation chỉ có `meta_dt_fallback` không chứng minh revision timestamp: giữ riêng để đối soát; nếu không có observation mang revision timestamp thì chưa gán kỳ/đếm. Không coi sai khác giữa meta.dt và revision timestamp là xung đột revision.
4. **Ẩn/xóa/không truy cập được trong batch; LIVE còn BL-THANH-48.** Không suy nguyên nhân từ nguồn vắng bản ghi, `badrevids`, lỗi mạng hay thiếu quyền. Dữ liệu staging hiện không có visibility ledger theo khóa; bộ lọc snapshot và số bản ghi bị loại không đủ làm tombstone cho LIVE. Correction tối thiểu có khóa, thời điểm kiểm tra, nguồn evidence và trạng thái `hidden`, `deleted` hoặc `inaccessible`; không kèm payload định danh. Cả ba trạng thái đều loại khóa khỏi bản tính lại dù nguồn cũ từng thấy nó; `inaccessible` chỉ là không xác minh được, không khẳng định đã xóa. Chỉ phục hồi khi có evidence công khai mới hơn được review. Bản chưa có correction chỉ diễn giải là quan sát trong nguồn đóng băng, không khẳng định vẫn công khai hiện tại. Không cập nhật/xóa Bronze hay serving LIVE trong plan này; cơ chế xử lý các đích đó vẫn cần Linh/Nhân chốt riêng.
5. **Kỳ và độ bao phủ.** Chỉ tính `revision_count` cho khóa đủ điều kiện, theo wiki/ngày/tuần/tháng UTC; tuần bắt đầu thứ Hai 00:00 UTC. Mỗi bucket mang phần giao với khoảng yêu cầu, đánh dấu bucket chưa trọn kỳ. Không cộng số dòng từ từng nguồn. Coverage giữ `unverified`, hoặc `gap` nếu có evidence khoảng thiếu từ registry; không nâng lên `verified` từ job thành công, checksum, pagination hay số đếm khớp. Giữ nguồn/snapshot, phương pháp và thời điểm kiểm tra đi kèm; bản ghi cách ly được báo riêng.
6. **Tính lại và publication.** Mỗi phiên bản là bản tính lại toàn khoảng yêu cầu từ input đóng băng, không cộng dồn vào phiên bản trước. Identity xác định từ phiên bản policy, wiki/khoảng/T0, manifest và checksum input đã sắp thứ tự, cùng corrections/coverage evidence đóng băng. Cùng identity retry trả lại đúng phiên bản đã kiểm tra; input/policy mới tạo phiên bản mới. Ghi vào staging riêng, xác minh rồi publish nguyên tử vào thư mục bất biến; lỗi giữa batch không tạo publication hợp lệ và không đổi bản trước. Chưa chọn cơ chế latest pointer, storage phục vụ hay endpoint; chỉ consumer đã duyệt mới được chọn phiên bản để phục vụ. Không đưa dữ liệu lịch sử qua streaming để né watermark, không sửa checkpoint/watermark LIVE.

## Recovery export và publication gate

`history_export --recovery-db --job-id --output` chỉ đọc registry và staging. Lệnh chỉ
được tạo bundle final khi job có trạng thái `completed`, không có `error_code`, route và
wiki khớp, số `rows`/`missing` khớp, và bridge đã có `pagination_complete=true` cùng
`cursor=null`. Snapshot phải có `source_sha256`, source file đúng snapshot, khoảng yêu
cầu hợp lệ và bounds hiệu dụng đúng phần giao giữa khoảng job với partition nguồn.

Bundle recovery dùng `manifest_version=2`, liên kết `{registry_id, job_id, route, rows,
missing}`, giữ `coverage=unverified`, và không chứa đường dẫn registry. Bridge recovery
ghi thêm SHA-256 của file staging; merge cuối đối chiếu lại checksum này, snapshot bounds,
scope yêu cầu, identity nguồn và registry ở chế độ chỉ đọc. Một job recovery chỉ được xuất
một lần trong cùng publication; duplicate, bridge chưa hết pagination, bundle thiếu liên
kết recovery hoặc staging đã đổi đều bị từ chối. `history_verify_bundle` vẫn chỉ xác nhận
integrity/provenance, không nâng coverage.

Luồng bắt buộc là `recovery registry → history_export → history_verify_bundle →
history_merge --recovery-db → verify publication`. Bundle tạm có thể được kiểm integrity
trước khi job hoàn tất, nhưng không được dùng làm input publication cuối.

## Phục vụ revision lịch sử (plan con 5)

**Đã được người dùng duyệt contract chi tiết và phạm vi sửa API/dashboard ngày 2026-11-28.** Chỉ triển khai plan con 5; demo tách LIVE. Không sửa Spark/Kafka/Cassandra/checkpoint hoặc quyền hiển thị dữ liệu định danh. Evidence và kết quả review nằm tại [plan con 5](plans/thanh-api-dashboard-lich-su.md).

### Nguồn phục vụ và giới hạn demo

- Chọn rõ một publication bất biến/expected `version_id` cho mỗi wiki qua cấu hình server; không nhận đường dẫn hoặc tự tìm latest từ HTTP. Full verify bằng verifier plan con 4 một lần khi nạp version cho mỗi API process, giữ daily counts/metadata/evidence đã xác minh trong bộ nhớ; GET không hash/scan revision hoặc đọc lại publication. Nạp từ snapshot nhất quán, nguồn đổi trong lúc nạp phải từ chối. Sai version/inventory/hash/schema/counts thì fail closed. Chỉ trả metadata đã whitelist, không trả manifest thô. Operator chọn lại phiên bản khi có correction, không sửa/cộng các bản cũ; không khẳng định revision vẫn công khai hiện tại.
- Cấu hình opt-in tại API: `HISTORY_PUBLICATIONS` là JSON map wiki → `{directory, version_id, dataset_kind}`; `dataset_kind` là `observed` hoặc `replay_fixture` do operator chỉ định đúng nguồn. `HISTORY_RECOVERY_DB` là đường dẫn registry tùy chọn. Không cấu hình thì không ảnh hưởng endpoint LIVE; không tự tạo file/thư mục/database. Không sửa shared Settings, Compose hoặc `.env.example` trong demo; phần tích hợp cấu hình chung bàn giao Trọng.
- Dùng `counts.parquet` theo ngày để tổng hợp lại day/week/month trên khoảng yêu cầu, không quét mọi revision mỗi request. Trước full verify, bước nạp kiểm trần manifest 1 MiB, tổng ba Parquet 32 GiB, 180.000.000 revision rows, 360.000.000 observation rows; tối đa 32 source manifests, 800 daily rows và file counts 4 MiB. Lỗi nạp chỉ làm nguồn history unavailable; quá trần trả capacity, không lấy một phần rồi coi là đủ. Đây là cap planning cho tối đa 24 tháng: bridge enwiki 25 ngày có 4.783.680 revision keys ngoại suy thành 139.9M; mẫu Parquet snapshot enwiki tháng 2026-10 có 1.032.534 rows, ngoại suy ×24 thành 24.8M; tổng khoảng 164.7M, làm tròn lên 180M. Observation cap bằng 2x revision cap. Parquet cap 32 GiB là gấp đôi planning cap cũ, không phải dự báo dung lượng đã đo. Manifest dump 12 tháng ghi `expected_bytes=7,339,974,354` nhưng trạng thái `downloaded_not_reconciled`; nhân đôi cho 14,679,948,708 expected compressed bytes (13.67 GiB), không suy ra kích thước Parquet. Chưa có publication 12/24 tháng đã reconcile để đo verify/startup hoặc chứng nhận coverage. Snapshot tạm có thể cần thêm tới 32 GiB dung lượng đĩa trong lúc nạp. Thay selection bằng cấu hình/reload process được kiểm soát, không có watcher hoặc verify lặp mỗi GET.
- `wiki` bắt buộc thuộc WIKI_ALLOWLIST; `start` và `end` phải có timezone, chuẩn hóa UTC, đi cùng nhau hoặc cùng bỏ trống (mặc định toàn scope publication). Khoảng `[start,end)` khác rỗng, không quá 24 tháng lịch, nằm trọn scope publication. Mỗi biên là 00:00 UTC hoặc đúng biên tương ứng của publication. Biên trong ngày khác bị 422 để không ước lượng từ một day count. Chưa chọn publication cho wiki → 404 `HISTORY_NOT_FOUND`; không tự dùng wiki khác hoặc biến thành 0.

### Endpoint và payload

Tất cả timestamp trả ISO UTC. `generated_at` là thời điểm tạo response, không phải thời điểm chứng minh dữ liệu đầy đủ. Ba endpoint GET chỉ đọc; không có nút/lệnh HTTP tạo job, retry, chạy recovery hoặc đổi publication.

| Endpoint | Query | Dữ liệu |
| --- | --- | --- |
| `/api/v1/history/revisions` | `wiki`, `start?`, `end?`, `period=day\|week\|month` (mặc định day) | `{data, wiki, start, end, period, dataset_version, dataset_kind, publication_start, publication_end, t0, policy_version, provenance, coverage, generated_at, source:"revision_batch"}` |
| `/api/v1/history/pages` | `wiki`, `start`, `end` bắt buộc theo biên publication/UTC ngày; `limit` 1–100 | `{wiki,start,end,dataset_version,coverage,total_revision_count,indexed_revision_count,missing_page_id_count,data:[{page_id,revision_count}]}`; xếp giảm theo revision, hòa theo page_id tăng |
| `/api/v1/history/coverage` | `wiki`, `start?`, `end?` theo cùng quy tắc publication | Cùng metadata publication nhưng không có period; `data` là các đoạn `{start,end,status,evidence}` phủ kín khoảng yêu cầu, không overlap; tối đa 200 đoạn, vượt thì capacity |
| `/api/v1/history/recovery-jobs` | `wiki`, `start`, `end` bắt buộc timezone-aware, `[start,end)`, tối đa 12 tháng lịch; `limit` 1–100 (mặc định 20) | `{data, wiki, start, end, limit, has_more, generated_at, source:"recovery_registry"}`; lọc job giao khoảng, sort id giảm dần, đọc limit+1 để báo has_more; không yêu cầu publication cho wiki |

`revisions.data` gồm `{bucket_start,bucket_end,interval_start,interval_end,partial,revision_count,coverage}` xếp bucket_start tăng dần; tối đa 400 hàng. Tuần bắt đầu thứ Hai 00:00 UTC, tháng lịch. interval là giao bucket với query; partial khi chưa trọn kỳ. Sum các ngày đúng phần giao để ra một kỳ, không cộng các period với nhau. Số 0 chỉ là không có khóa đủ điều kiện quan sát trong bucket đã tính, không có nghĩa toàn nguồn không có revision. Không tự tạo bucket ngoài scope hoặc điền 0 khi nguồn/API lỗi. Response lỗi nếu daily inventory thiếu/trùng, số đếm âm hoặc không khớp scope publication; không âm thầm bỏ hàng lỗi.

`history/pages` đọc chỉ mục SQLite bên ngoài publication được cấu hình qua `HISTORY_PAGE_INDEXES` (JSON map wiki → đường dẫn do operator chọn), mở read-only, khóa với wiki/version/bounds của publication và đối chiếu tổng ngày với `revision_count`. Chỉ revision eligible có `page_id > 0` được xếp hạng; thiếu ID được đếm riêng. Kết quả không phải trend_score, không chứng minh dữ liệu đầy đủ. Index chưa có, sai version hoặc lỗi trả 503 source `page_index`. Dashboard tra tên hiện tại từ Wikipedia, không suy là tên lịch sử, và dùng ID nếu tra không được.

Tùy chọn thử nghiệm `HISTORY_PAGE_ROLLUPS` là JSON map wiki → `{path,source_sha256,rollup_sha256}` để tăng tốc xếp hạng của chính publication đóng băng. Rollup được dựng tách biệt từ chỉ mục ngày, ghim wiki/version/bounds và hash; query dùng tổng theo tháng cộng phần ngày biên, hoặc chỉ mục tổng đã tính khi bounds khớp chính xác toàn scope/default 12 tháng. Không cộng Top-N trung gian. API kiểm hash/identity lúc khởi động, mỗi request đọc SQLite riêng read-only và kiểm fingerprint; sidecar được chọn nhưng lỗi/mất/sai hash hoặc file thay đổi trả 503 `page_index`, không fallback âm thầm. Wiki không chọn rollup giữ đường query ngày cũ; schema/output/status v1 và `T_x` không đổi. Hash/fingerprint yêu cầu thư mục do operator kiểm soát bất biến, không chứng minh upstream hay chống writer đối kháng. Producer/consumer review kỹ thuật; chưa rollout local LIVE, benchmark enwiki và Final-Checker còn chờ.

`provenance` chỉ gồm danh sách `{source_id,source_kind,snapshot,start_utc,end_utc}` của input và `correction_count` toàn publication; không trả đường dẫn local, export raw manifest, username/IP/title/comment, cursor hoặc payload nguồn. Những timestamp/source/snapshot thiếu giữ null, không suy từ tên file. Bounds nguồn không chứng minh coverage. `dataset_kind=replay_fixture` luôn có nhãn fixture ở UI, không trộn với dữ liệu quan sát thật.

Coverage publication chỉ là `unverified`/`gap` theo evidence đóng băng của chính version. Tách interval tại mọi biên query và biên evidence giao query. Mỗi đoạn mang `evidence` là list các record đang phủ đoạn, `[]` khi không có. Record whitelist `{start_utc,end_utc,status,source,snapshot,method,checked_at,evidence_sha256}` giữ bounds gốc; deduplicate theo toàn bộ record và sort tăng dần theo đúng thứ tự các field vừa liệt kê, coi snapshot null như chuỗi rỗng khi sort. Đoạn không có evidence là unverified; bất kỳ gap đang phủ đoạn nào thắng unverified. Hai đoạn liền nhau chỉ gộp khi status và list evidence giống nhau. Coverage bucket/envelope cũng dùng các đoạn này: gap nếu phần giao chứa một đoạn gap, còn lại unverified. Registry/job mới không được tự sửa coverage/counts của version này. Không tính phần trăm đầy đủ hoặc nâng verified vì checksum, pagination, ACK, số dòng hay completed.

`recovery-jobs.data` whitelist `{id,wiki,start,end,kind,coverage,route,status,failures,next_attempt,checked_at,error_code,observed_revision_rows,snapshot_id}`. `observed_revision_rows` lấy từ rows, giữ null nếu chưa có; không coi là revision_count sau hợp nhất. kind/route/status/error_code chỉ nhận enum đã định nghĩa trong recovery, snapshot dạng YYYY-MM hoặc null; dữ liệu bất thường làm request lỗi đã che chi tiết. Không trả snapshot_file, DB path, cursor, offsets hoặc source payload. Empty query hợp lệ trả `data:[]`, `has_more:false`; registry chưa cấu hình/hỏng/bận trả 503, không giả làm danh sách rỗng.

Enum job serving: kind `candidate|heartbeat|checkpoint|offset|resume_rejected`; route `kafka|sse|recentchanges|snapshot`; status `queued|running|retry|waiting|completed|failed`; error_code null hoặc `collector_resume_required|downstream_resume_required|snapshot_required|interrupted|api_busy|source_error`. id là integer dương, failures là integer không âm, observed_revision_rows là integer không âm hoặc null; không nhận boolean thay integer. coverage chỉ `unverified|gap`. Các timestamp cần timezone và chuẩn hóa UTC; start < end, snapshot_id kiểm tháng hợp lệ. Enum mới cần review contract, không cho chuỗi lỗi tự do lọt qua API/UI.

Reader registry mở SQLite `mode=ro`, query_only và transaction đọc nhất quán, kiểm application_id/user_version; timeout/budget đọc tối đa 2 giây. Không dùng `Registry` constructor, writer lock, `immutable=1` trên DB WAL đang chạy, đổi PRAGMA journal mode, checkpoint hoặc reset job. API chỉ quan sát status; checked_at có thể cũ dù request vừa trả, UI phải ghi rõ.

Lỗi giữ envelope hiện hành `{"detail":{"code","message",...}}`: 422 `INVALID_QUERY`, 404 `HISTORY_NOT_FOUND`, 503 `DEPENDENCY_UNAVAILABLE` (source `revision_batch` hoặc `recovery_registry`) hoặc 503 `CAPACITY_EXCEEDED`. Không đưa đường dẫn/raw exception vào response/log. Lỗi lịch sử không làm endpoint LIVE hay trang khác mất chức năng; health Cassandra hiện tại không dùng để kết luận lịch sử đã sẵn sàng.

### Dashboard, demo và nghiệm thu

Thêm một trang **Lịch sử revision**, giữ 4 trang hiện tại. Chọn wiki, khoảng UTC và kỳ day/week/month; hiển thị số revision quan sát đủ điều kiện, biểu đồ theo kỳ, version/provenance, nhãn partial/unverified/gap, và bảng recovery riêng. Dùng khoảng mặc định từ publication, giải thích end exclusive và giới hạn biên ngày. Khi chưa có publication/lỗi/thiếu registry phải hiển thị đúng trạng thái, không thay fixture/0 hoặc dùng response cũ khác version; không nối đường biểu đồ qua bucket thiếu/lỗi. Chỉ cộng số đếm cùng version/query/period đã xác minh.

Kiểm chứng tối thiểu: timezone tương đương và DST, thứ Hai/tháng lịch/partial, query ngoài scope và biên trong ngày bị từ chối, daily row thiếu/trùng, checksum/version lỗi, zero khác unknown, gap không mất khi completed, optional registry không cản revision chart, WAL read-only không reset running, giới hạn/hết budget/lỗi nguồn, privacy taint toàn payload, mock API + AppTest. Chạy REPLAY fixture ít nhất 24 giờ qua batch thật với nhãn fixture và expected counts độc lập; mở thêm demo publication viwiki quan sát thật từ plan con 4. Demo dùng process/cổng local riêng, không restart/rebuild hoặc đổi selection của LIVE đang chạy. Không làm plan con 6 trong lượt này.

## Dự thảo continuity revision — Thành, Linh, Nhân, Mạnh (chưa áp dụng)

**Quyết định policy 2 cho EKS (2026-12-01):** Theo yêu cầu người dùng, T_x của từng wiki chỉ tiến hoặc giữ nguyên; không dùng các nhánh rewind, overlap trước T_x hay quét RecentChanges định kỳ của policy 1 bên dưới cho writer policy 2. Worker Kafka và worker bù độc lập; Kafka backlog chỉ làm T_x chờ, chỉ gọi RecentChanges từ T_x trong gap SSE đã ghi nhận hoặc phạm vi ngoại lệ được người dùng cho phép. Job ngoài thứ tự không cho phép nhảy qua phần chưa hoàn tất; mỗi lần công bố T_x tối đa 5 phút cho đến khi contract được sửa. Revision đến muộn được hợp nhất idempotent cùng invalidation/generation trong một transaction mà không lùi T_x; gap hoặc conflict có bằng chứng ảnh hưởng trước T_x phải giữ bằng chứng, chặn công bố không an toàn và trả 503 khi cần, không tự coi full hay gọi nguồn trước T_x. Thiếu thông tin giữ mốc và không bịa dữ liệu. Dữ liệu, trạng thái, fence và generation phải nhất quán với reader; publication cố định không trở thành continuity LIVE. V1 giữ ngữ nghĩa cũ và không tự đổi payload; policy 2 dùng giao diện versioned. Người viết code tự review thay đổi và ảnh hưởng liên module; các mô tả rewind của v1 dưới đây là lịch sử/legacy, không áp dụng cho policy 2 EKS.

**PostgreSQL policy 2 cô lập:** schema version 3 tách khỏi schema 2 legacy; khởi tạo không tự chuyển schema cũ. Trong giai đoạn chuẩn bị, trigger chặn thay đổi T_x và xóa state, committer/dispatcher policy 2 chưa được bật; reader v1 từ chối schema 3. Migration opt-in từ snapshot SQLite giữ fence và kiểm tra count/hash trong transaction; offset cũ lưu quarantine, không là checkpoint Kafka EKS. Gap collector đã đóng được giữ và đối chiếu count/hash; gap đang mở được lưu làm bằng chứng cách ly cùng fence, chưa suy ra biên kết thúc. Role reader chỉ gọi hàm đọc đã kiểm soát, không đọc trực tiếp bảng, ghi hay đọc quarantine. Hàm lấy state và số revision quan sát trong cùng transaction, từ chối khi wiki có fence, conflict hoặc issue; không công bố coverage. Khôi phục phải giữ quyền và kiểm lại schema, bao gồm cấm PUBLIC gọi hàm. Các thành phần này chưa chứng minh quiescence, provenance nguồn hay cutover; phải kiểm thử và nối nguồn theo các pha sau trước khi T_x được phép tiến.

Với migration shadow từ snapshot đã được kiểm integrity khi capture, có SHA-256 ghim và lưu độc quyền, `prechecked_snapshot_sha256` cho phép đọc trực tiếp snapshot thay vì backup và `quick_check` lại. Caller phải bảo đảm kiểm integrity khi capture và quyền độc quyền; hàm không tự xác minh các điều kiện đó. Đường này yêu cầu schema `wp_shadow_*`, journal DELETE, không sidecar, hash khớp và file không đổi trong lúc nhập; vẫn kiểm wiki và đối chiếu count/hash các bảng trong transaction. Không dùng chế độ này cho file có writer hoặc coi checksum là bằng chứng coverage.

Trong schema cô lập, observation gián đoạn SSE đã đóng có thể được ghi lại và chia thành các job chỉ nằm trong biên observation và không trước T_x. Việc tạo fence và job là một transaction; nhận job và lưu trang đều kiểm tra lại các biên fence. Gap giao với phần từ scope đến trước T_x được ghi issue và fence trong cùng transaction, không lùi T_x; reader từ chối nếu gap cũ còn đó, kể cả khi thiếu issue do state không nhất quán. Observation hiện do caller cung cấp và **chưa chứng thực nguồn**: chưa được dùng làm căn cứ gọi RecentChanges trên LIVE hoặc tiến T_x. Adapter, phân quyền ghi và kiểm chứng nguồn thuộc các bước nối nguồn sau.

Migration lưu block worker, operator gap, retired fence, page ID conflict/audit và mốc đồng bộ gap dưới dạng bằng chứng cách ly, kiểm tra số dòng/hash trong transaction và giữ fence. Các bản ghi này không tự kích hoạt worker hoặc cấp phép bù; reader từ chối khi bằng chứng còn chưa được xử lý. Bảng policy 2 không nhận diện được làm migration rollback. Giữ nguồn và bằng chứng, không xóa trạng thái để vượt gate.

Adapter thử nghiệm đọc snapshot nhất quán từ nhật ký SQLite của collector, kiểm tra identity và ghim identity theo wiki, từ chối nếu các gap đã nhập bị thay đổi hoặc biến mất. Adapter chưa xử lý gap đang mở và trả lỗi trong trường hợp đó. Identity và tính nhất quán của nhật ký không chứng minh liveness, quyền sở hữu file, provenance của nguồn hay dữ liệu Kafka; chưa dùng adapter để vận hành LIVE hoặc cho phép tiến T_x.

Nguồn RecentChanges thử nghiệm có thêm `fetch_with_page_ids`: mỗi observation gồm `(revision_id, event_time, event_type, page_id)`, `page_id` thiếu là null, ID không hợp lệ làm trang lỗi. Phương thức `fetch` legacy vẫn trả tuple ba trường; dispatcher schema 2 không nhận tuple bốn trường. Đường mới được nối vào dispatcher policy 2 cô lập, chưa nối canonical hay LIVE.

Dispatcher policy 2 thử nghiệm dùng giới hạn và cursor của job trong Gap đã ghi nhận, lưu trang và page ID cùng receipt trong transaction, cooldown dùng chung và giữ marker khi kết quả request không chắc chắn. Có thể đóng stage bù nằm sau T_x để worker Kafka xử lý độc lập; đóng stage không tiến T_x và phải kiểm lại Gap. Đây là adapter cô lập, chưa chứng thực nguồn collector hoặc cho phép commit T_x và chưa bật trong LIVE.

Stage policy 2 thử nghiệm lưu `page_id` theo job/revision cùng trang nguồn; page ID mới có thể bổ sung giá trị null, còn hai ID khác nhau giữ evidence và chặn job. Đây chỉ là stage cô lập, chưa chứng thực nguồn hay cho phép commit canonical.

Schema policy 2 cũ có thể được nâng cấp stage page ID bằng thao tác offline tường minh sau backup và dừng writer. Các observation đã có nhận page ID null; job, cursor và T_x được giữ. Schema thiếu một trong hai bảng stage hoặc có hư hại khác bị từ chối và rollback; initializer không tự nâng cấp.

**Trạng thái:** dự thảo đã có implementation opt-in cô lập theo yêu cầu thực hiện liên tục của người dùng ngày 2026-11-28. Người viết code tự review contract và ảnh hưởng tới các module liên quan; không thay contract publication hoặc enum coverage cũ. Xem [plan khởi tạo](plans/thanh-tx-bootstrap-contract.md), [plan worker](plans/thanh-tx-continuity-worker.md) và [plan API](plans/thanh-tx-continuity-api.md).

**Đề xuất EKS lịch sử, không áp dụng cho policy 2:** Các ý tưởng interval, overlap trước T_x và rewind trong đề xuất cũ đã được thay bằng quyết định policy 2 ở trên. [Plan EKS](plans/thanh-eks-continuity-scale.md) là nơi theo dõi các bước còn lại; không thay cấu hình runtime hiện tại.

**Review kỹ thuật producer/consumer:** consumer yêu cầu giữ nguyên payload và policy_version=1 của API v1, đọc snapshot PostgreSQL nhất quán, giữ SQLite trong giai đoạn chuyển đổi; metric job dùng endpoint riêng. Producer đề xuất `coverage_epoch` độc lập với generation hiển thị, chỉ đổi khi rewind/conflict hoặc sự kiện làm batch không an toàn: generation hiện tăng với từng sự kiện Kafka, nếu dùng để hủy mọi batch sẽ gây starvation. Commit kiểm epoch và lease token; batch tối đa ba job giữ fence đến khi mọi fetch liên quan kết thúc an toàn. Dùng một egress dispatcher tuần tự và cooldown chung; takeover chỉ khi bảo đảm dispatcher cũ không còn request. Hai review này là kỹ thuật bằng agent, không thay xác nhận human producer/consumer tại BL-THANH-58.

**Đề xuất continuity LIVE mới — đang triển khai, chưa áp dụng:** Theo yêu cầu người dùng, `T_x` chỉ tiến hoặc giữ nguyên; tách trạng thái LIVE, Kafka chờ xử lý, SSE gián đoạn và chưa xác định. Chỉ bù RecentChanges cho khoảng SSE gián đoạn hoặc app ngừng; không bù vì Kafka backlog. Gap ghi bền trong lúc bù, chuyển Full sau pagination, dedup và commit an toàn; sự cố vẫn lưu lịch sử. Tín hiệu ngắt chỉ là quan sát: EOF/lỗi transport báo ngay khi ứng dụng nhận được, mạng im lặng phải chờ timeout; heartbeat tiến trình khi backoff hoặc reader bị Kafka backpressure không chứng minh kết nối SSE. Cần tín hiệu trạng thái bền và checkpoint tiến độ đã xác nhận/đã xử lý của tất cả partition trước khi tiến `T_x`; không suy từ đồng hồ hay ACK đơn lẻ, và không xem chúng là bảo đảm tuyệt đối event-time từ Wikimedia. Conflict chặn công bố; late revision được hợp nhất mà không lùi `T_x`, invalidation và generation phải nhất quán. Unknown giữ mốc, không tự gọi RecentChanges hoặc gán Gap. Consumer cần endpoint/policy mới, giữ nguyên v1 vì v1 có semantics rewind và gán gap theo phút trống; không thay raw Kafka envelope hay nội dung v1 âm thầm. Thiết kế cụ thể và rollout cần review producer/consumer, kiểm restart, retention, stage lần fetch riêng và schema/downgrade; chưa được dùng làm bằng chứng cho LIVE hiện hành.

Consumer đề xuất policy 2 có trạng thái `live|kafka_backlog|sse_gap|unknown` tại snapshot và segment `full|data|gap|pending` cho khoảng dữ liệu: `pending` biểu thị chưa xác nhận, không khẳng định mất SSE. Bucket chỉ trả `revision_count` chính thức khi toàn bucket full; các trạng thái khác trả null và tách `observed_revision_count`. Một repair gap có thể được đọc an toàn nếu producer chứng minh snapshot nhất quán; fence không an toàn hoặc conflict vẫn 503. Việc hoàn tất bù, dữ liệu và generation phải commit cùng transaction trước khi đổi gap thành full. Đây là đề xuất đang review, chưa thay các endpoint/validator v1.

**Prototype observed-only policy 2 — chưa áp dụng:** producer/consumer review kỹ thuật đồng ý một reader nội bộ đếm trực tiếp revision canonical cùng transaction đọc `wiki`, scope, T_x, generation và số invalidation. Reader không dùng chỉ mục/cache, không trả coverage hoặc kết luận Full; conflict vẫn chặn, invalidation được giữ bền và các reader/materialization khác vẫn bị chặn. Số này chỉ là observed, không chứng minh nguồn đầy đủ. Chưa có endpoint, source proof, migration hay rollout LIVE.

**Telemetry ACK-prefix opt-in — thử nghiệm, không phải proof:** marker do SSE reader tạo theo FIFO; ledger riêng lưu epoch, marker, thời điểm, hash cursor và vector offset exclusive của prefix ACK cùng transaction. Cursor-only không tạo offset; Kafka topic/partition/offset được kiểm tra, nhưng fingerprint cấu hình chưa xác thực cluster/topic ID. Epoch đóng, metadata lỗi hoặc backpressure chặn telemetry và làm collector dừng khi bật tùy chọn; mặc định không đổi. Ledger không chung transaction với checkpoint cursor; crash, restart, thiếu baseline hoặc nguồn im lặng không chứng minh trạng thái nguồn, coverage hay cho phép tiến T_x. Chưa tích hợp scheduler/consumer LIVE.

**Review kỹ thuật plan con worker policy 2 (2026-11-30):** producer yêu cầu kiểm atomically `query_start >= T_x` tại claim/dispatch, không chỉ scheduler; job stale khi T_x/epoch thay đổi không được tái dùng receipt hoặc tự mở rộng bounds. Nếu phát hiện Gap hoặc conflict có bằng chứng ảnh hưởng trước T_x, giữ T_x và fail-closed/503, không gọi trước T_x hay công bố Full giả. Consumer yêu cầu giữ endpoint/validator v1 nguyên semantics, state/counts/generation/fence và stream evidence đọc cùng snapshot, Gap chỉ dựa bằng chứng gián đoạn, backlog/unknown không phải Gap; lỗi/conflict 503 và xóa kết quả UI cũ. Review kỹ thuật cho phép phát triển policy mới cô lập; chưa chứng minh provenance/retention hay cho phép rollout LIVE.

**Review kỹ thuật page ID policy 2 (2026-11-30):** row/receipt schema mới bind page_id rõ ràng (kể cả null) cùng wiki/revision/time/type, stage/attempt/source/cursor; không dùng digest schema cũ làm bằng chứng schema mới. Page ID thiếu/null nghĩa metadata chưa biết, không bỏ revision hợp lệ; ID sai kiểu hoặc không dương fail-closed. Null→ID hợp lệ cập nhật metadata + generation/invalidation phù hợp trong transaction, không tăng revision/minute hay lùi T_x; ID A→B hoặc timestamp/type xung đột giữ evidence, chặn công bố và không tiến offset/T_x. Không tự cập nhật publication/ranking bất biến hoặc xóa invalidation consumer. Đây là draft thử nghiệm, provenance nguồn/consumer index/LIVE chưa được chứng minh.

**Bổ sung page ID local opt-in (đang nghiệm thu):** worker lookup revision của đúng wiki, lưu queue và receipt bền; chỉ điền page ID đang null theo kết quả API, cùng transaction ghi audit và tăng generation, không thay số revision/minute hay lùi T_x. Mapping là trang API đang gắn với revision tại thời điểm tra, không khẳng định định danh trang lịch sử bất biến. Page ID mâu thuẫn giữ dữ liệu cũ, ghi conflict và fence; thiếu mapping vẫn pending. Không tự cập nhật index/publication Trending hiện có; consumer policy 2 và rollout đầy đủ còn mở.

**Ngoại lệ đối soát local một lần do người dùng cho phép (đang nghiệm thu):** khoảng cũ thiếu tín hiệu SSE có thể được ghi bền theo từng wiki với start đúng T_x tại lúc cấp quyền và end không ở tương lai. Đây là `operator_authorized_unknown`, không giả là gap SSE được ghi nhận. Sau khi xử lý backlog Kafka, worker lấy RecentChanges từ T_x trong phạm vi được duyệt; fence giữ khi lỗi, T_x chỉ tiến cùng commit dữ liệu. Khoảng này được ưu tiên hơn tiến LIVE, quyền không mở rộng sang thời gian khác và không tự tháo fence cũ. Người dùng đại diện reviewer đã cho phép ngoại lệ này; vẫn cần nghiệm thu state thật và consumer policy mới.

**Biên ACK/gián đoạn local (đang nghiệm thu):** người dùng chọn chỉ bù RecentChanges từ thời điểm ghi nhận SSE ngắt. Nếu không có timestamp revision nguyên giây trong khoảng từ T_x đến thời điểm ngắt thì request đầu tiên vẫn bắt đầu trong gap. Với EOF/lỗi transport, việc kết nối lại ngay sau tín hiệu ngắt, không có lỗi/restart xen giữa, cùng ACK Kafka hiện tại đủ mọi partition đã xử lý, là bằng chứng vận hành theo collector hiện tại rằng hàng đợi cũ đã drain; worker có thể tiến đến thời điểm báo ngắt mà không gọi RC trước đó. Không suy điều này từ collector dừng hoặc tín hiệu thiếu/mơ hồ; giữ T_x khi không đủ chứng cứ. Không thay policy API v1 hay chứng minh tuyệt đối nguồn Wikimedia.

**Tách writer local policy 2 (đang nghiệm thu):** theo yêu cầu người dùng, một worker Kafka và một worker bù chạy độc lập theo wiki trên cùng canonical SQLite. Khóa shared chỉ mở cho policy 2 có guard T_x đơn điệu; khóa riêng theo vai trò ngăn hai worker cùng vai trò và khóa chung chặn worker legacy. SQLite tuần tự hóa các transaction; commit bù phải kiểm lại T_x, fence, conflict và block cùng transaction ghi revision và tiến T_x, không lùi. Worker bù kiểm ACK và chờ khi Kafka chưa xử lý đến mốc quan sát. Thiết kế này thay giới hạn một writer trong draft page ID đối với local policy 2, không áp dụng tự động cho EKS; cần kiểm chứng runtime và scale riêng trên storage EKS. Người dùng đại diện reviewer đã yêu cầu tách; nghiệm thu cuối còn mở.

**Xếp hạng trang continuity policy 2 (đang nghiệm thu):** `GET /api/v2/history/continuous-pages-scope?wiki=...` trả scope, T_x, as_of, generation và policy_version=2; `GET /api/v2/history/continuous-pages?wiki=...&start=...&end=...&limit=...` trả cùng metadata, biên UTC `[start,end)`, `observed_revision_count`, `indexed_revision_count`, `missing_page_id_count` và Top-N `{page_id,revision_count}`. Số observed là số thực có trong canonical, không khẳng định completeness sau T_x; indexed + missing = observed, chỉ ID hợp lệ được xếp hạng. Một snapshot ghim state, fence, conflict và số liệu; fence hợp lệ bắt đầu đúng tại T_x không che số quan sát, nhưng fence khác, conflict, block hoặc state không hợp lệ trả 503. Phạm vi tối đa 24 tháng lịch. Truy vấn 12 tháng enwiki trên SQLite có thể mất hơn một phút. Người dùng đại diện reviewer đã yêu cầu nối Trending với continuity; nghiệm thu runtime còn mở.

**Revision continuity local policy 2 (đang nghiệm thu):** `GET /api/v2/history/continuous-revisions` nhận `wiki`, `start`, `end`, `period=minute|5min|15min|hour|day|week|month`, trả revision và segment theo cùng snapshot an toàn của policy 2. Trước T_x là full theo policy; fence đang bù từ T_x được biểu diễn là gap, các phút phía sau có hoặc không có revision quan sát lần lượt là data hoặc gap. Worker quan sát riêng sao chép các khoảng ngắt SSE đã ghi vào canonical; từ T_x trở đi các khoảng ấy là gap kể cả khi cùng phút có data, và gap còn mở kéo dài tới cuối query. Snapshot ledger mất bằng chứng cũ bị từ chối; nếu đồng bộ quá 120 giây, query có phần sau T_x trả 503. Khoảng ngắt mới được phản ánh sau lần đồng bộ tiếp theo; thiếu bảng quan sát ở kho policy 2 cũ chưa chứng minh đã đồng bộ ledger. Bucket có gap trả `revision_count=null` và giữ `observed_revision_count`; không biến dữ liệu chưa biết thành 0. Fence không an toàn, block hoặc conflict trả 503. API v1 không đổi. Người dùng đại diện reviewer đã yêu cầu nối dashboard với continuity; nghiệm thu cuối còn mở.

**PostgreSQL policy 2 trên EKS (đang nghiệm thu):** ba endpoint scope trang, xếp hạng trang và thống kê revision hỗ trợ PostgreSQL theo wiki được chọn. Một giao dịch chỉ đọc giữ cùng generation cho T_x, Gap và số quan sát. Phân quyền đọc qua các view theo wiki; API trả 503 khi thiếu state an toàn, mất kết nối hoặc truy vấn revision sau T_x với ledger đã cũ. Fence PostgreSQL được hiển thị thành Gap khi bắt đầu đúng T_x và nằm trong khoảng ngắt SSE đã ghi. Fence migration vẫn chặn đọc. Ohio chọn PostgreSQL cho enwiki và viwiki. Wiki chưa được chọn dùng SQLite nếu đã cấu hình. API v1 và publication giữ nguồn hiện tại.

Trên Ohio, worker repair thử tiến T_x bằng ACK của collector và checkpoint Kafka trước. Khi đường LIVE chưa thể tiến, repair dùng RecentChanges cho khoảng nửa mở bắt đầu đúng tại T_x, dài tối đa 5 phút và kết thúc ít nhất 120 giây trước đồng hồ PostgreSQL. Cùng cơ chế này xử lý Gap SSE, thiếu ACK hoặc mốc offset và backlog. Kafka tiếp tục xử lý độc lập. Khi đã có tác vụ, repair giữ nguyên biên và tiếp tục từ cursor đã lưu. Nguồn lỗi hoặc thiếu trang thì thử lại sau. Khoảng nằm ngoài giới hạn an toàn 29 ngày không được truy vấn.

Sau khi đọc hết các trang, repair đối soát revision theo `(wiki, revision_id)`, bổ sung Page ID khi có, rồi ghi bằng chứng RecentChanges và tiến T_x trong cùng giao dịch. Xung đột giờ sự kiện, loại sự kiện hoặc Page ID giữ T_x đứng yên. Kafka đến sau được hợp nhất vào revision đã đối soát và số đếm giữ nguyên. Revision đến muộn chưa từng ghi nhận vẫn được lưu cùng cảnh báo kiểm tra. Biên gián đoạn SSE và bằng chứng cũ được giữ lại. Xem [BL-THANH-76](plans/thanh-repair-recentchanges-chung.md).

**Ledger ACK collector Ohio:** ACK luôn theo thứ tự tiền tố đã được Kafka xác nhận. Collector có thể ghi mốc tổng hợp mỗi 5 giây và ghi mốc cuối khi đóng phiên có kiểm soát. Reader tiếp tục đọc ledger v3 và đối chiếu checkpoint từng partition. Chỉ dọn mốc trung gian trước giới hạn đã commit của cả hai wiki, giữ mốc đầu/cuối phiên và ACK đã ghim. Thiếu bằng chứng thì bỏ lượt dọn. T_x chạm Gap thì worker gọi RecentChanges từ đúng T_x, kể cả khi thiếu log ngắt SSE.

**Biểu đồ Giờ của dashboard:** `GET /api/v2/hourly/overview` và `GET /api/v2/hourly/trending` nhận `wiki` và `hours=2|4|8|16|24`. Trending nhận thêm `namespace=0|1|2|3` tùy chọn và `limit=1..100`. Hai endpoint dùng cùng mốc cuối giờ đã tính từ Silver theo wiki, trả các biên UTC `[window_start,window_end)`. `data` của Overview là số liệu từng giờ có quan sát trong khoảng đang chọn. Trường bổ sung `previous_data` chứa các dòng cùng định dạng trong kỳ UTC liền trước có cùng độ dài, từ cùng snapshot. `observed_hours` chỉ đếm kỳ đang chọn. `data` của Trending là Top-N điểm xu hướng của cả khoảng và `page_activity` chứa chuỗi giờ của từng trang. Giờ thiếu dữ liệu vắng mặt. Khi chưa công bố bản tổng hợp, API trả 503.

**Nhóm theo phút và giờ:** Mỗi kỳ bắt đầu tại mốc UTC tương ứng. Kỳ 5 hoặc 15 phút bắt đầu ở phút chia hết cho 5 hoặc 15 trong giờ. `interval_start` và `interval_end` là phần giao với khoảng `[start,end)`. Trần là 733 kỳ mỗi truy vấn. Publication và frozen continuity vẫn dùng ngày, tuần, tháng.

**Xác nhận Data/Gap local (2026-11-30):** Người dùng đại diện reviewer xác nhận bucket `data` trả số revision quan sát được, không khẳng định đầy đủ; bucket có `gap` trả `revision_count=null`, giữ riêng số quan sát. Xác nhận này chốt cách diễn giải Data/Gap của policy 2 local, không tự xác nhận mọi điều khoản contract hoặc nghiệm thu EKS.



1. **Phạm vi và mốc.** Quản lý độc lập mỗi wiki, `[scope_start,T_x)` theo UTC `[start,end)`; `T_current` là thời điểm server UTC thực tế khi đọc. `T_x` khởi tạo từ cuối đoạn snapshot trực tiếp liên tục đã kiểm file/nạp và phạm vi theo policy của project; không lấy mốc tải hay end publication trộn bridge. State mới không tự ghi đè coverage của publication đã công bố.
2. **Nhãn continuity.** `full` áp dụng trong `[scope_start,T_x)` theo quy ước nguồn/quy trình project, không khẳng định đầy đủ tuyệt đối hoặc tương đương `verified` cũ. Sau `T_x`, bucket phút có ít nhất một revision quan sát là `data`, các bucket còn lại là `gap`, không kết luận gap chắc chắn mất sự kiện. Cắt bucket chứa `T_x`/`as_of` tại đúng biên; ngoài phạm vi trả không có thông tin, không gán gap.
3. **Bù và giữ mốc.** Mỗi lượt cố định `as_of=now`, `end=min(T_x+5 phút,as_of-2 phút)`; nếu `end<=T_x` thì chờ. RecentChanges truy vấn `[max(scope_start,T_x-5 phút),end)`, chỉ tiến frontier qua `[T_x,end)`; polling 1 phút, độ trễ 2 phút và overlap 5 phút có thể cấu hình. Phát hiện conflict/correction ở overlap phải xử lý trước khi tiến. Giới hạn nguồn hiện hữu theo bridge/worker, quá retention phải chờ snapshot thích hợp. Phải hoàn tất pagination, `missing=0` hoặc có correction/evidence đã được chốt, không có conflict chưa xử lý, dữ liệu canonical và chỉ số phục vụ đã commit trước khi tiến `T_x`. Khóa writer/lease và generation ngăn hai worker ghi đè hoặc reader nhìn thấy nửa trạng thái; retry từ checkpoint bền vững.
4. **Hợp nhất.** Khóa `(wiki,revision_id)` cho revision `edit|new`; phân biệt sự kiện SSE không có revision, không chặn hay thay đổi pipeline LIVE. Revision SSE đã xử lý phải có dấu vết durable trong kho canonical trước khi bỏ ghi trùng; RC đến trước hay sau SSE đều chỉ tính một lần. Giữ provenance; conflict thời gian/page và visibility không tự giải thích, xử lý theo contract nguồn và BL-THANH-48. RC hiện chưa lưu `page_id`; việc mở rộng payload là thay đổi contract riêng, không tự hứa Trending đầy đủ.
5. **Đến muộn và công bố.** Mốc an toàn 2 phút/overlap 5 phút giảm rủi ro nhưng không bảo đảm mọi dữ liệu muộn đã xuất hiện. Khi phát hiện revision muộn là khóa mới, hoặc correction/conflict thực sự ảnh hưởng kết quả trước `T_x`, lưu correction, thu hồi full của đoạn ảnh hưởng và đưa `T_x` về đầu bucket phút chứa event, nhưng không trước `scope_start`; duplicate SSE/RC cùng dữ liệu không rewind. Vô hiệu hóa số liệu ảnh hưởng và công bố cùng generation nhất quán; không giả định transaction ACID xuyên SQLite/Cassandra/Spark. Chỉ tiến lại sau đối soát; crash ở từng bước không được công bố số cũ kèm full mới.
6. **API opt-in cô lập.** `GET /api/v1/history/continuity?wiki=...&start=...&end=...` trả `wiki,scope_start,tx,as_of,lag_seconds,segments:[{start,end,status}],policy_version,generation,revision_count,conflict_count`; `status=full|data|gap`, UTC. `GET /api/v1/history/continuous-revisions` thêm `period=day|week|month` và `data` chứa biên bucket/interval, revision_count, observed_revision_count, coverage. Bucket giao nhiều segments dùng trạng thái bảo thủ `gap > data > full`: `revision_count=null` khi có gap, còn `observed_revision_count` luôn là số revision quan sát, không hàm ý dữ liệu đầy đủ; tổng observed của bucket bằng revision_count envelope. `as_of` cố định một lần trong request; nếu đồng hồ lùi làm `as_of < T_x`, báo lỗi đồng hồ, không trả lag âm hoặc full tương lai. Khoảng query phải nằm trong `[scope_start,as_of)` và không rỗng, ngoài phạm vi trả 422, không gán gap. Tối đa 24 tháng lịch, 100.000 segments và 733 buckets. Reader thấy cùng generation của `T_x` và dữ liệu. Kho canonical thiếu/hỏng hoặc có conflict chưa giải quyết trả lỗi; conflict chặn count toàn wiki bằng 503, không giả 0. Bucket full rỗng hợp lệ trả 0. `HISTORY_CONTINUITY_DATABASES` chọn SQLite read-only theo wiki. Không dùng endpoint cũ `/history/coverage` để âm thầm đổi enum.
   Trong lúc RecentChanges đang đối soát hoặc cần khôi phục sau gián đoạn, reader trả 503 cho wiki liên quan; chỉ phục vụ lại sau khi khoảng được commit hoàn chỉnh. Hàng rào bền vững được ghi trước khi truy vấn nguồn và gỡ cùng transaction cập nhật canonical, không tự gỡ khi retry hoặc conflict.

### Dự thảo page ID và xếp hạng continuity local — chưa áp dụng

- Phân biệt completeness của revision với metadata trang: khi revision đã tồn tại đúng `(wiki,revision_id,event_time)`, một observation page ID hợp lệ có provenance phù hợp có thể bổ sung giá trị null mà không đổi revision count, phút, offset hoặc T_x. Chỉ khi provenance, chỉ mục xếp hạng ngày/trang, số có/thiếu ID và generation được cập nhật cùng transaction; các quy tắc late revision và rewind của contract hiện hành giữ nguyên. Lặp cùng ID phải idempotent. ID hoặc timestamp mâu thuẫn phải lưu bằng chứng bền, giữ fence và 503 theo contract hiện hành, không tự chọn giá trị.
- Canonical chỉ một writer theo wiki; bộ lookup chỉ ghi stage riêng. ID từ receipt bridge v1 không được coi là đã xác thực; receipt v2 băm wiki, scope, revision, thời gian, event type, page ID và count, nhưng chỉ chứng minh nội dung đã pin, không chứng minh nguồn Wikimedia. Bước kiểm và dùng phải cùng snapshot; provenance nguồn và quyền áp dụng cần chứng minh riêng. Không dùng draft để ghi canonical hay công bố T_x.
- Endpoint xếp hạng continuity dự kiến tách khỏi publication `/history/pages`, trả phạm vi UTC, T_x, generation, Full/Data/Gap và observed/indexed/missing cùng snapshot; indexed + missing = observed. Top-N chỉ là tập con có page ID và không khẳng định xếp hạng toàn bộ khi thiếu metadata. Fence/conflict hay index chưa đồng bộ trả 503; lỗi không biến thành số 0. Tên trang hiện tại không chứng minh tên lịch sử.
- Producer/consumer review kỹ thuật đồng ý có điều kiện: cần chốt reader/fence linearization, migration/rollback, provenance, single writer, index cập nhật nguyên tử, test crash/race và đối soát; chưa triển khai hoặc thay quy tắc hiện hành ở mục 4–6. Final-Checker review sau khi có evidence.

### Dự thảo local: scope locator continuity v2 — chưa rollout

`GET /api/v2/history/continuity-scope?wiki=<wiki>` chỉ đọc cấu hình SQLite local `HISTORY_CONTINUITY_DATABASES`; trả `{wiki,scope_start,tx,as_of,generation,policy_version:1}` với mốc UTC và `Cache-Control: no-store`, kể cả response lỗi. Không nhận path, start/end hay timestamp của client. Wiki ngoài allowlist, tham số lạ hoặc lặp → 422; wiki chưa cấu hình → 404; state thiếu/hỏng, fence/conflict, đồng hồ lùi hoặc backend PostgreSQL → 503. Một read transaction SQLite pin state/fence/conflict; response là ảnh tại thời điểm đọc, không bảo đảm tuyến tính hóa khi fence xuất hiện sau khi transaction bắt đầu. Endpoint chỉ xác định phạm vi, không chứng minh dữ liệu nguồn đầy đủ hay trao quyền Full; request continuity/revision sau đó phải tự kiểm fence và phạm vi. Producer/consumer đã review kỹ thuật draft; chưa thay v1, chưa rollout hoặc thay human approval.

### Dự thảo định danh Kafka và checkpoint — chưa áp dụng (BL-THANH-63)

Đề xuất key checkpoint `(wiki, instance_id, cluster_id, topic_id, partition)`, kèm tên topic để đối chiếu; `instance_id` phải được operator cấp và bảo vệ độc lập, không tin nhãn worker tự khai. Kafka local và EKS hiện có cùng cluster ID mặc định nhưng topic ID khác: không copy offset giữa hai instance, không reset broker và không coi cluster ID/topic name là định danh đủ. Metadata broker còn cần xác thực nguồn và cơ chế ngăn thay đổi topic trong handover; kiểm metadata hai lần không tự tạo giao dịch nguyên tử với PostgreSQL.

Checkpoint cũ thiếu instance/topic ID được giữ trong quarantine với provenance chưa biết, không tự gán identity hiện tại. Topic bị recreate, identity/partition mismatch, metadata thiếu hoặc checkpoint ngoài retention phải giữ fence và không tiến checkpoint/`T_x`; continuity opt-in không an toàn trả 503 theo contract tương ứng, không trả Full hay 0 giả. Trước khi tiến offset cần bằng chứng đã đọc và phân loại **mọi record** trong dải, kể cả record không thuộc wiki; canonical, checkpoint và conflict/fence cần giao dịch nhất quán. Mỗi lần công bố `T_x` vẫn tối đa 5 phút theo contract hiện hành.

Offset là `next_offset` exclusive; khoảng xử lý là `[start,end)`. Record lỗi hoặc chưa phân loại không được tự bỏ qua; bước nhảy offset có thể do cơ chế broker và không tự chứng minh mất dữ liệu. Identity chưa xác thực hoặc proof hết hạn phải giữ trạng thái chưa biết ngay cả khi không ghi được fence; API/UI không lộ offset hoặc endpoint. Consumer cần xóa kết quả continuity cũ khi gặp 503, còn LIVE activity và publication v1 vẫn độc lập.

Writer policy 2 thử nghiệm nhận từng record gốc theo offset liên tiếp, phân loại trước khi ghi, kiểm retention và identity được ghim, rồi ghi revision, minute và checkpoint trong cùng transaction. Conflict giữ bằng chứng và không tiến checkpoint; revision trễ trước T_x giữ fence, không lùi T_x. Identity, retention và record do caller cung cấp chưa tự chứng minh broker thật hoặc quyền cutover; chưa dùng writer này cho production hoặc tiến T_x.

Probe Admin thử nghiệm trên Linux đọc cluster ID, topic ID và partition trực tiếp hai lần từ broker, đối chiếu baseline và từ chối nếu metadata đổi hoặc thiếu. Instance ID vẫn do operator cấp; hai lần đọc không loại trừ race giữa metadata, consumer và PostgreSQL, không chứng thực broker hay cấp quyền cutover. Confluent Kafka trên Windows đã quan sát UUID topic bị cắt; probe từ chối chạy trên Windows.

Worker Kafka shadow chỉ mở schema `wp_shadow_*` đã khởi tạo và có checkpoint, dùng DSN từ biến môi trường, cùng bootstrap broker cho Admin và consumer, không tự seed offset, không tiến T_x và không công bố coverage. Lệnh yêu cầu cờ shadow tường minh; lỗi cấu hình hoặc nguồn dừng worker. Đây chưa là bằng chứng quyền/cách ly trên EKS hay permission để cutover.

Tín hiệu collector thử nghiệm được đọc ACK, trạng thái kết nối và Gap từ cùng một snapshot SQLite, kiểm identity của ledger, rồi lưu vào PostgreSQL theo wiki. Collector không kết nối hoặc chưa có ACK trả trạng thái unknown; dữ liệu sai, sequence lùi, identity đổi, vector ACK lùi hoặc thay đổi nội dung của marker đã lưu bị từ chối. Bản lưu chỉ là observation, không tự chứng thực nguồn hoặc cho phép tiến T_x; committer phải kiểm freshness, nguồn và checkpoint Kafka trước khi công bố. Phần nhập PostgreSQL đang phát triển, chưa dùng để tiến T_x.

Hàm tính đề xuất tiến LIVE kiểm ACK còn mới, kết nối bao phủ T_x, checkpoint đủ mọi partition và không vượt biên Gap đã ghi; mỗi đề xuất tối đa năm phút. Backlog giữ mốc, Gap tại T_x không tiến, thiếu bằng chứng trả unknown. Đây chỉ là phép tính không có quyền ghi; kết quả không chứng minh nguồn và không tự cấp phép commit. Committer phải kiểm lại mọi evidence trong transaction; nếu fence cho Gap ở phía trước vẫn tồn tại, cập nhật frontier của fence cùng transaction với T_x.

Preflight LIVE PostgreSQL thử nghiệm đọc state, ACK, identity, checkpoint, Gap, fence và issue trong một snapshot read-only; thiếu bảng, guard hay identity trả unknown. Preflight chỉ đưa ra đề xuất, không ghi hoặc cấp quyền tiến T_x và không thay phép kiểm lại trong transaction commit.

Committer LIVE shadow thử nghiệm chỉ cài vào schema `wp_shadow_*`; role không đăng nhập sở hữu hàm cập nhật, trigger chặn ghi trực tiếp và giới hạn mỗi lần tăng tối đa 300 giây. Hàm khóa state, kiểm lại identity/ACK/checkpoint/Gap/fence/issue cùng transaction trước khi cập nhật T_x và fence. Đây là cơ chế thử trên state giả, chưa chứng thực collector hoặc cấp phép production/cutover; bù Gap vẫn phải hoàn thiện riêng.

Đường thử Gap trong PostgreSQL shadow chỉ nhận batch đã đóng có chuỗi trang đầy đủ; ghi revision, page ID, số phút và dấu batch cùng transaction, không đếm trùng revision Kafka. Đường thử ghim ACK cố định sau Gap, chờ checkpoint Kafka tới mốc đó và kiểm lại batch trước khi tiến T_x qua phần đã bù tối đa 300 giây; mốc đã xử lý và gỡ fence được ghi cùng transaction. Reader shadow chỉ bỏ chặn phần có bằng chứng bù. Chưa có chứng thực nguồn hay phân quyền production; không áp dụng đường này vào canonical thật.

Dispatcher thử nghiệm chỉ bàn giao đăng ký khi đang rảnh và không còn batch mở; tiến trình mới kế thừa thời điểm được gọi nguồn tiếp theo. Crash hoặc request chưa rõ kết quả vẫn không được tự takeover, và không dùng việc bàn giao làm bằng chứng coverage.

Đây là nháp từ review kỹ thuật producer và consumer bằng agent, chưa chốt schema, runtime, migration, quyền DB hay linearization đọc API so với fence; cần review producer/consumer và Final-Checker trước khi áp dụng. Classifier hoặc audit dựa trên metadata do caller cấp không phải proof nguồn, quiescence hay quyền cutover. `KafkaWriter.apply` và committer PostgreSQL hiện giữ fail-closed.


### Dự thảo API continuity snapshot v2 — chưa áp dụng

**Trạng thái:** prototype opt-in đang thử canary cô lập trên EKS, chưa phục vụ traffic dashboard công khai, chưa thay contract v1 hoặc cho phép cutover/cập nhật `T_x`. Review kỹ thuật producer và consumer bằng agent đã xét capture bounds, receipt, fence và ý nghĩa hiển thị; đây không thay cho xác nhận của các producer/consumer con người theo BL-THANH-58. Xem [plan EKS](plans/thanh-eks-continuity-scale.md).

- **Nguồn và trust:** producer lấy SQLite online backup từ một read transaction đã ghim, giữ nguyên fence/conflict, không chứng minh writer/request khác đã dừng. Receipt gồm wiki, scope, `tx`, generation, fence/conflict, `capture_lower`, `capture_upper`, SHA-256 và kích thước snapshot; receipt có canonical JSON và digest được neo độc lập từ producer tin cậy. Selection `HISTORY_FROZEN_SNAPSHOTS` là JSON map wiki → `{path, receipt, receipt_sha256}`; `HISTORY_FROZEN_SNAPSHOTS_SHA256` là SHA-256 của canonical JSON selection. Digest không phải chữ ký hay tự chứng minh nguồn: operator phải bảo vệ selection/digest và bảo đảm snapshot bất biến trên storage chỉ đọc, không có writer. Receipt/S3 VersionId phải được ghim và kiểm tra cùng SHA khi truyền. Snapshot cũ thiếu bounds trước khi ghim không được gán thời gian hồi tố.
- **Thời gian:** producer lấy `capture_lower` trước `BEGIN` của lần ghim thành công, `capture_upper` ngay sau khi ghim view; các lần retry có fence rollback trước khi thử lại. Bắt buộc `scope_start < tx <= capture_lower <= capture_upper` và fail closed nếu quan sát đồng hồ lùi. View được ghim tại một thời điểm trong khoảng capture; `snapshot_cutoff=capture_lower` chỉ là **biên trên event-time để truy vấn**, không chứng minh state đã được biết chính xác tại cutoff. Snapshot là một phiên bản lịch sử tĩnh; revision/correction đến sau có thể làm coverage hiện tại khác snapshot. Không suy Full hiện tại hoặc nối dữ liệu snapshot sang LIVE.
- **Interface đề xuất:** `GET /api/v2/history/frozen-continuity` và `GET /api/v2/history/frozen-continuous-revisions` nhận `wiki,start,end` có timezone, thêm `period=day|week|month` cho series. Query là `[start,end)`, nằm trong `[scope_start,snapshot_cutoff]`, không quá 24 tháng; range ngoài biên hoặc tham số sai trả 422. Response giữ `wiki,scope_start,tx,generation,revision_count,conflict_count,policy_version,segments`; series thêm `period,data` với bucket và `coverage=full|data|gap`. Các trạng thái/đếm phản ánh duy nhất view đã chụp theo policy, không chứng nhận upstream tuyệt đối hay hiện tại.
- **Phân biệt snapshot với LIVE:** v2 trả `source_mode=frozen`, `is_live=false`, `snapshot_cutoff`, `cutoff_semantics=event_time_upper_bound`, `capture_start`, `capture_end`, `server_now`, `snapshot_backfill_lag_seconds` bằng cutoff trừ `tx`, và `snapshot_age_seconds_min/max` tính từ hai biên capture. V2 không dùng `as_of` hay `lag_seconds` theo nghĩa hiện tại của v1. Consumer phải nêu rõ khoảng capture và snapshot tĩnh, không hiển thị lag snapshot như độ trễ LIVE; khoảng mặc định và các query không vượt cutoff.
- **Fail closed:** thiếu/sai selection, receipt, digest, wiki, `scope/tx/generation`, file hoặc snapshot bị thay đổi, đồng hồ server trước capture, fence/conflict, WAL/SHM/journal sidecar hoặc lỗi đọc → 503; không trả 0 thay dữ liệu thiếu. API kiểm hash và state snapshot trước/sau query; bản sao độc lập không chứng minh cutover. Ranh giới trust là storage được bảo vệ khỏi writer khác, không dựa vào check symlink/hash như bảo đảm chống mọi TOCTOU từ actor có quyền ghi.
- **Giới hạn thử nghiệm:** kiểm query sai trước hash; một process cho phép tối đa một request v2 đang chạy, request cạnh tranh trả 503 `CAPACITY_EXCEEDED`, giữ slot tới khi worker thực sự kết thúc kể cả client ngắt. Đây không phải giới hạn toàn cluster: canary phải dùng một replica và một Uvicorn worker, tách LIVE, đo tải thực tế trước rollout.
- **Giới hạn và nghiệm thu:** prototype hiện băm toàn bộ file snapshot trước và sau mỗi request. Một phép đo EKS trên node `m7i-flex.large`, pod giới hạn CPU 500m, đọc tuần tự hai lượt SHA-256 file enwiki 3.417.718.784 byte mất **51,127 giây**; không gồm query SQLite/network/dashboard và không phải SLA. Cần ghi evidence trong plan, đo lại với tải thực tế. Chưa chuyển traffic chính hoặc công khai khi chưa có thiết kế lưu trữ bất biến, latency phù hợp, contract producer/consumer được chốt và review. Test tối thiểu gồm swap receipt/wiki/hash, file sửa giữa query, fence/conflict, clock lùi, bounds/range sai, commit writer trước/sau pin, read-only không sidecar, v1 không đổi và UI ghi rõ snapshot.
