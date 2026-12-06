# Collector LIVE — Thành

**Canary ACK trên broker bind mount E:** Tạm dừng sử dụng
`history_ack_canary` trên broker LIVE. Trong lần chạy 2026-11-30, Kafka dừng
khi xử lý yêu cầu xóa topic canary vì `AccessDeniedException` lúc đổi tên
thư mục partition trên mount E:. Không xóa topic hay thư mục Kafka để thử
lại; chẩn đoán mount và nghiệm thu phục hồi broker trước khi tiếp tục.
Chi tiết: [plan continuity](../../docs/plans/thanh-tx-continuity-worker.md).

### Collector continuity local

Collector local có thể chạy checkpoint và ACK telemetry trong Docker volume bền
`wikipulse-local-collector-continuity-state`. Với cấu hình demo `history-live` hiện có:

```powershell
docker build -f ingestion/collector/Dockerfile.continuity -t wikipulse-collector-continuity:local ingestion/collector
docker compose -p wikipulse-history-live -f docker-compose.yml -f artifacts/history-live-compose.yml -f ingestion/collector/continuity-compose.yml --profile live up -d --no-deps --force-recreate --no-build collector
```

Khởi động lại collector tạo một khoảng ngắt cần xử lý; không tự xóa volume hoặc
reset checkpoint. Compose này dành riêng `RUN_ID=history-live` và broker local;
không dùng với instance khác khi chưa kiểm identity. Đọc ACK từ volume phải dùng
container có cùng volume ở chế độ chỉ đọc. Telemetry không tự cấp evidence cho
worker hoặc cho phép tiến T_x; cấu hình collector này không tự hoàn thiện continuity.

### Quan sát kết nối thử nghiệm

Collector có tùy chọn `--live-observations <đường-dẫn.sqlite>` để ghi riêng các
quan sát kết nối SSE và lỗi publish Kafka. Mặc định tính năng tắt. File gắn với
fingerprint URL nguồn, broker, topic và `RUN_ID`; không chứa payload, user hay IP.
Nó dùng một writer và có thể đọc snapshot SQLite/WAL bằng reader riêng.
Ví dụ, nối thêm tùy chọn vào lệnh collector LIVE:

```powershell
python -m ingestion.collector.app.main --live-observations artifacts/collector-state/live-observations.sqlite
```

`sse_eof`/`sse_transport_error` là quan sát transport, `kafka_publish_failed`
không được coi là bằng chứng SSE mất kết nối; `sse_reader_error` là lỗi parser
hoặc chưa xác định và cũng không chứng minh SSE ngắt. `restart` chỉ xác nhận process đã
khởi động lại; lỗi khác sau khi kết nối được ghi là `collector_error` (chưa xác định).
`restart` không xác định thời điểm lỗi; `collector_stopped` chỉ ghi khi vòng
collector thoát có kiểm soát. Sau crash, mất heartbeat hoặc khi trạng thái quá cũ,
consumer phải coi kết nối là chưa xác định; không suy LIVE từ record cuối.
Nếu reader bị backpressure, không
suy ra trạng thái SSE từ việc không thấy dữ liệu. Ledger không chứa offset barrier,
không chứng minh coverage, không cập nhật `T_x`, chưa điều khiển bù RecentChanges
hay dashboard. Ghi ledger lỗi làm collector dừng để không phát bằng chứng giả.
Mỗi kết nối thành công có epoch riêng: EOF/lỗi transport hoặc lỗi Kafka đóng epoch
trước khi ghi loại sự cố; ngắt có kiểm soát và reconnect cũng đóng epoch cũ. Reader
cũ chỉ được đóng đúng epoch của mình. Sau process crash, record epoch cũ không là
bằng chứng kết nối đang sống; khi mở lại ledger, epoch đó được vô hiệu hóa.

Tùy chọn thử nghiệm `--ack-prefix-telemetry` yêu cầu `--live-observations` trỏ tới
ledger mới riêng: reader tạo marker theo FIFO; chỉ sau ACK liên tiếp, ledger ghi
epoch, thời gian marker/ghi, hash cursor và vector offset exclusive theo partition
trong cùng transaction. Cursor-only không tự tạo offset hoặc baseline. Topic trong
ACK được đối chiếu với cấu hình; identity nguồn/broker/topic chỉ là fingerprint cấu
hình, không xác thực cluster/topic ID. Telemetry thiếu, lỗi, epoch đóng hoặc queue
đầy làm collector dừng khi bật tùy chọn; mặc định không đổi. Ledger và checkpoint
không chung transaction; sau crash trạng thái nguồn vẫn unknown. Kết quả chỉ là
quan sát ACK, không chứng minh coverage, nguồn LIVE, hay cho phép tiến T_x.

### Worker backlog không lùi T_x

`history_monotonic_run` chỉ đọc Kafka, lưu revision và offset trong một transaction,
không gọi RecentChanges và không tự tiến T_x. Cần canonical từng wiki có đủ offset
cho các partition, collector telemetry, image đọc volume `:reader`, và cluster/topic ID
được kiểm tra với broker. Khi thiếu tín hiệu ACK, worker chờ; khi đổi identity sau poll,
canonical được fence để xử lý thủ công. Lệnh mặc định chạy một batch; `--loop` tiếp tục
chạy, `--max-records` giới hạn batch tối đa 20.000 record và `--poll-seconds` là thời gian chờ khi chưa có
backlog. Việc này không chứng minh source liên tục hay cho phép công bố Full.

```powershell
docker build -f ingestion/collector/Dockerfile.continuity -t wikipulse-collector-continuity:reader ingestion/collector
.\.venv\Scripts\python.exe -m ingestion.collector.app.history_monotonic_run `
  --canonical E:/data/wikipulse/continuity/live-20261128/viwiki/canonical.sqlite `
  --wiki viwiki --cluster-id <cluster-id> --topic-id <topic-id> --max-records 2000 --loop
```

Writer đặt guard trong canonical để từ chối T_x lùi. Không chạy worker v1 song song;
revision đến muộn hoặc identity Kafka thay đổi tạo block/fence cần đối soát.
`--enable-continuity` là chế độ thử opt-in: sau khi xử lý ACK prefix, worker xét
đoạn thuộc epoch SSE hiện tại hoặc gap ngắt đã quan sát; thiếu chứng cứ, có fence,
hoặc T_x trước thời điểm bắt đầu ghi ledger thì giữ mốc. Gap được chọn theo thứ tự
thời gian từ T_x và RC chỉ bắt đầu tại T_x. Khi fetch lỗi, fence vẫn giữ và lần sau
fetch mới sau restart hoặc khi epoch/khoảng thay đổi. Khi phân trang gặp cooldown
hoặc nguồn tạm thời quá tải, trang đã tải được giữ trong RAM của attempt hiện tại;
nếu Kafka có backlog, dữ liệu không được commit cho đến khi backlog được xử lý.
Đây chưa thay API policy 1 hay chứng minh dữ liệu Wikimedia đầy đủ.

Chỉ khi người vận hành cho phép đối soát một lần khoảng không đủ tín hiệu, thêm
`--authorize-gap-start <T_x-UTC> --authorize-gap-end <end-UTC>` cùng
`--enable-continuity`. Hai mốc phải có múi giờ, start phải đúng T_x khi cấp quyền,
end không được ở tương lai; khoảng này được ghi bền theo wiki trong canonical và
được ưu tiên xử lý sau backlog, kể cả khi restart không truyền lại flag. Worker
chỉ gọi RecentChanges từ T_x và dừng ở end; quyền này không biến các khoảng chưa
xác định khác thành gap đã quan sát. Một fence cũ không khớp vẫn chặn xử lý và
cần được đối soát riêng. Tra page ID tạm dừng khi khoảng được duyệt còn chờ.

Sau khoảng được duyệt, worker có thể đọc ACK của kết nối SSE cũ nếu thời gian
kết nối/đóng và epoch trong ledger không mơ hồ. Mốc chỉ tiến tới marker có ACK
được Kafka xử lý; nếu chưa có bằng chứng nối tới gap tiếp theo, worker chờ.
Reader cần image chứa `read_historical_ack_snapshot`, chọn bằng `--reader-image`.
Liên hệ epoch dựa trên thời gian quan sát, không khẳng định nguồn không mất sự kiện.
Nếu đoạn từ T_x đến thời điểm ngắt không chứa mốc giây nào có thể là timestamp
revision, worker có thể bù gap: truy vấn RecentChanges vẫn bắt đầu từ giây đầu
tiên trong gap. Nếu có mốc giây ở đoạn chưa xác định và không có bằng chứng
drain hợp lệ, worker chờ.
Với EOF/lỗi transport, nếu ledger ghi kết nối lại liên tiếp không có lỗi xen
giữa, collector đã drain hàng đợi trước kết nối mới; khi ACK Kafka hiện tại đã
được xử lý đủ mọi partition, worker có thể tiến đến đúng thời điểm báo ngắt.
Không áp dụng suy luận này cho collector dừng, lỗi publish hay restart không rõ.

Để chạy hai worker local độc lập trên canonical policy 2 đã có guard đơn điệu,
chạy hai lệnh sau trong hai terminal với cùng wiki và ID Kafka. Lệnh thứ nhất
chỉ xử lý Kafka; lệnh thứ hai chỉ xét LIVE/ACK và bù gap. Dùng đường dẫn và ID
thực tế của từng wiki; không chạy đồng thời worker legacy trên cùng canonical.
Trước khi chạy, build reader từ mã hiện tại; image này chỉ đọc ledger và không
thay image hoặc khởi động lại collector đang chạy.

```powershell
docker build -f ingestion/collector/Dockerfile.continuity -t wikipulse-collector-continuity:reader-current ingestion/collector
.\.venv\Scripts\python.exe -m ingestion.collector.app.history_monotonic_run `
  --canonical <canonical.sqlite> --wiki <enwiki-or-viwiki> `
  --cluster-id <cluster-id> --topic-id <topic-id> `
  --reader-image wikipulse-collector-continuity:reader-current `
  --shared-policy2 --max-records 20000 --loop --poll-seconds 0.1
.\.venv\Scripts\python.exe -m ingestion.collector.app.history_gap_run `
  --canonical <canonical.sqlite> --wiki <enwiki-or-viwiki> `
  --cluster-id <cluster-id> --topic-id <topic-id> `
  --reader-image wikipulse-collector-continuity:reader-current --loop --poll-seconds 2
```

Reader hiện xử lý hai marker ACK đảo thứ tự trong cùng giây chỉ khi khoảng đảo
không chứa timestamp revision nguyên giây; đảo qua mốc giây vẫn bị từ chối.
Nếu không đọc được snapshot collector trong vòng xử lý, gap worker báo `unknown`,
giữ T_x và thử lại; lỗi khác có thể dừng worker và được ghi bằng mã lý do an toàn.
Không coi `unknown` là Gap hay bằng chứng có thể tiến T_x.
Kafka worker cũng báo `unknown` và không poll khi snapshot collector tạm không
đọc được, rồi thử lại; lỗi identity Kafka hoặc lỗi không thuộc trường hợp này
vẫn dừng theo guard hiện có. Khi cập nhật code phải khởi động lại role Kafka để
tiến trình nhận phiên bản mới; không reset offset hoặc xóa fence.

Khóa shared và transaction SQLite chỉ dành cho local; không coi đây là khóa
phân tán hoặc phương án scale nhiều pod trên EKS.
Trong log Kafka, `tx_before` và `tx_after` là hai lần đọc state tại đầu và cuối
batch; gap worker có thể tiến T_x giữa hai lần đọc. Không dùng hiệu giữa hai mốc
để kết luận worker Kafka tự tiến T_x.

Để API revision hiển thị chính xác các khoảng SSE đã ghi nhận sau T_x, chạy thêm
worker quan sát cho mỗi wiki. Worker này chỉ sao chép khoảng ngắt vào canonical;
không gọi RecentChanges và không thay đổi T_x. Nó kiểm tra identity của ledger,
giữ các khoảng cũ và từ chối snapshot nếu bằng chứng cũ biến mất. Không restart
collector khi build image chỉ đọc:

```powershell
docker build -f ingestion/collector/Dockerfile.continuity -t wikipulse-collector-continuity:reader-gaps ingestion/collector
.\.venv\Scripts\python.exe -m ingestion.collector.app.history_observed_gaps_run `
  --canonical <canonical.sqlite> --wiki <enwiki-or-viwiki> `
  --reader-image wikipulse-collector-continuity:reader-gaps --loop --poll-seconds 30
```

API policy 2 đọc cùng snapshot SQLite. Sau khi bật worker này, nếu thông tin đồng
bộ quá 120 giây hoặc đồng hồ bị lệch, truy vấn có phần sau T_x trả 503; khoảng
trước T_x vẫn đọc được. Khoảng ngắt mới hiển thị sau lần đồng bộ tiếp theo, không
phải ngay lập tức. Thời gian 120 giây là giới hạn phát hiện worker dừng, không
phải cam kết độ trễ dữ liệu nguồn hay bằng chứng coverage đầy đủ.

Để bổ sung ID song song mà không chặn worker Kafka, chạy thêm worker riêng với
cùng canonical và queue bền của wiki:

```powershell
.\.venv\Scripts\python.exe -m ingestion.collector.app.history_pageid_run `
  --canonical <canonical.sqlite> --wiki <enwiki-or-viwiki> `
  --queue <pageid-lookup.sqlite> --limit 50 --loop --poll-seconds 180
```

Worker này và gap worker dùng chung khóa/cooldown Wikimedia; khi khóa đang bận,
worker ID thử lại ngắn, sau một batch thành công chờ `--poll-seconds`. Không
truyền cùng queue cho worker Kafka khi worker ID riêng đang chạy. Ví dụ local dùng
180 giây để ưu tiên quota cho worker bù; có thể điều chỉnh theo tải thực tế.

Bổ sung `--pageid-queue <đường-dẫn.sqlite>` để worker tra `page_id` còn thiếu
qua API revision của cùng wiki; `--pageid-limit` tối đa 50, `--pageid-every`
điều chỉnh tần suất sau các batch Kafka. Queue và receipt lưu bền; retry tiếp tục
sau restart. Chỉ cập nhật metadata, không đổi số revision hoặc T_x; ID chưa tra
được vẫn để null. Nếu page ID mâu thuẫn, giữ dữ liệu cũ và tạo conflict/fence.
API trả trang gắn với revision tại thời điểm tra, không khẳng định định danh trang
chưa từng thay đổi trong lịch sử. Không commit queue hoặc payload LIVE vào repo.

## Ledger collector trên EKS

Collector EKS dùng PVC `collector-live-ledger` và ghi SSE/ACK vào
`/var/lib/wikipulse/collector/observations.sqlite`. Manifest PVC và patch collector
nằm trong `eks/collector-ledger-pvc.yaml` và `eks/collector-ledger-patch.yaml`;
thay `COLLECTOR_IMAGE_DIGEST` bằng digest image đã build trước khi áp dụng patch.
PVC Ohio yêu cầu 5 GiB. `--ack-prefix-flush-seconds 5` lưu vector ACK liên tiếp
tối đa một lần mỗi 5 giây khi có mốc mới và ghi mốc cuối khi đóng phiên có kiểm soát.
Chế độ mặc định 0 ghi như trước. Ledger giữ schema v3.

Image collector cần `psycopg[binary]==3.2.13` khi bật dọn ACK. Trên Ohio, cài
`eks/collector-ack-prune-view.sql` với biến psql `ledger_schema` và `ledger_reader`
cho từng schema. Cấu hình hai Secret reader qua `COLLECTOR_ACK_PRUNE_ENWIKI`
và `COLLECTOR_ACK_PRUNE_VIWIKI`. Collector lấy giới hạn đã commit từ cả hai wiki,
tự dọn từng lô tối đa 5.000 dòng mỗi phút. Dùng log `ack_prune` để kiểm tra.
Sao lưu bằng SQLite online backup trước khi bật dọn lần đầu.

Chiến lược `Recreate` giữ một collector ghi ledger tại một thời điểm, nên rollout
có gián đoạn ngắn. Không xóa PVC khi cập nhật hoặc khởi động lại collector. Ledger
chỉ có quan sát từ lúc collector mới khởi động; không suy ra trạng thái trước đó.
Collector ghi telemetry không tự nối worker PostgreSQL hay cho phép tiến T_x.
PostgreSQL continuity của demo dùng `deploy/eks/postgres.yaml` và Secret
`wikipulse-postgres`; trên cụm hai node hiện tại có thể áp dụng thêm
`eks/continuity-postgres-demo-patch.yaml` để đặt CPU request 50m, giữ CPU limit.
PVC PostgreSQL 100 GiB phát sinh chi phí lưu trữ và không được xóa khi cập nhật pod.

Deployment `eks/policy2-live-shadow.yaml` chạy hai worker Kafka shadow riêng cho
enwiki/viwiki, cùng đọc ledger trên PVC collector và ghi vào schema
`wp_shadow_eks2_<wiki>` của PostgreSQL. Thay `SHADOW_IMAGE_DIGEST` bằng digest
image continuity trước khi tạo. Pod được đặt cùng node collector vì PVC ledger
ReadWriteOnce; rollout dùng `Recreate`. Mỗi worker khởi tạo shadow tại ACK hiện tại,
lưu checkpoint riêng theo wiki và tiếp tục checkpoint đó sau restart. Biên khởi tạo
chỉ dành cho shadow, không chứng minh lịch sử đã đủ. Worker chưa tiến T_x, chưa bù
RecentChanges hoặc kết nối API; revision đến trước mốc tạo issue/fence như policy 2.
Không dùng schema shadow để phục vụ hoặc thay canonical. Hai container hiện dùng
Secret PostgreSQL chung; cần tách quyền trước khi đưa writer vào production.

Job `eks/policy2-viwiki-import-job.yaml` và `eks/policy2-enwiki-import-job.yaml`
nhập snapshot local đã ghim S3 version và SHA-256 vào schema shadow riêng. Trước
khi tạo Job, thay `SHADOW_IMAGE_DIGEST` bằng image continuity có boto3; Job dùng
service account `history-loader`, kiểm checksum trước nhập và giữ fence cùng offset
local trong quarantine. Không dùng bản import để cutover khi chưa đối soát nguồn,
Kafka và evidence; không xóa schema/PVC để chạy lại khi Job bị gián đoạn.
Với snapshot được `history_eks_snapshot` kiểm tra tại local và được ghim SHA-256,
importer shadow dùng trực tiếp file tải độc quyền sau khi đối chiếu hash, thay vì
tạo thêm SQLite backup và chạy lại `quick_check`. Cách này không áp dụng cho file
đang được writer sử dụng; importer vẫn kiểm schema, đếm và hash dữ liệu trước commit.

## Continuity worker riêng từng wiki

**Phần lịch sử — không dùng cho cơ chế local hiện tại.** Các lệnh và mô tả
`history_continuity_run` bên dưới thuộc worker cũ, có thể rewind `T_x` hoặc truy vấn
overlap trước `T_x`; chúng không đáp ứng policy đơn điệu mới. Để vận hành local,
dùng các worker tách riêng trong mục [Worker backlog không lùi T_x](#worker-backlog-không-lùi-t_x):
Kafka, gap, quan sát gap và page ID. Không chạy worker cũ song song trên cùng canonical.

### Canary policy 2 cô lập

`history_continuity_v2_canary` là runner thử nghiệm, dùng database tạm do Python tạo
và xóa sau khi chạy. Nó đọc tối đa một batch Kafka bằng consumer không group/commit,
với offset bắt buộc chỉ định cho từng partition, rồi thử RecentChanges `enwiki`
trong `[2026-11-29T17:17:34.736317Z, 2026-11-29T17:18:34.736317Z)`. Lock và cooldown API dùng
đường dẫn operator cung cấp; khi các worker dùng E: phải trỏ tới lock chung E:.
Ngoại lệ này chỉ ghi trạng thái lock/cooldown, không sửa canonical hay offset LIVE.

```powershell
python -m ingestion.collector.app.history_continuity_v2_canary `
  --kafka-bootstrap 127.0.0.1:39092 --kafka-ipv4-loopback --topic <topic> `
  --cluster-fingerprint <64-hex> --topic-fingerprint <64-hex> `
  --offset 0=<offset-da-kiem-tra> `
  --api-lock E:/data/wikipulse/recentchanges-bridge/.wikipulse-wikimedia-api
```

Thêm `--offset` cho mọi partition. Không tự chọn offset mới; thiếu partition, offset
ngoài retention hoặc lỗi nguồn thì dừng. Identity và evidence do runner mô phỏng,
không xác thực broker hay tính đầy đủ nguồn; thời gian worker là giả. JSON chỉ chứa
số tổng hợp, không phải proof coverage, LIVE hoặc cho phép publication/cutover.
`--kafka-ipv4-loopback` là tùy chọn cho Kafka local trả metadata `localhost` nhưng
chỉ lắng nghe IPv4; bỏ flag để giữ cấu hình Kafka mặc định.

### Kiểm tra metadata Kafka chỉ đọc

`history_kafka_cli_identity.inspect_identity(...)` chạy Kafka CLI 3.9 trong container
được chỉ định bằng `docker exec`, mỗi lệnh là danh sách args, không dùng shell và
không khởi động/dừng container. Nó đọc cluster ID, topic ID và tập partition hai lần,
so với các giá trị đã pin độc lập; thiếu, sai định dạng hoặc khác nhau sẽ báo lỗi.
Bootstrap chỉ chấp nhận `localhost:<port>` hoặc `127.0.0.1:<port>` trong container;
deadline chung cho bốn lệnh tối đa 30 giây. Stdout được đọc tối đa 100.000 byte,
stderr bị loại; ngoại lệ không chứa nội dung CLI. Giới hạn thời gian không phải SLA
cho việc tạo tiến trình của hệ điều hành hoặc thời gian tài nguyên hệ thống thu hồi.
Khi timeout helper yêu cầu dừng CLI và chờ cleanup có giới hạn. Nếu process chưa
được thu hồi hoặc reader chưa kết thúc (ví dụ process con giữ stdout), helper khóa
các lần kiểm tra tiếp trong cùng process; cần điều tra trước khi khởi động lại.
Không chạy helper theo chu kỳ khi chưa giải quyết nguyên nhân. Việc dừng Docker CLI
không chứng minh tiến trình Kafka CLI bên trong container đã thoát.

```python
from ingestion.collector.app.history_kafka_cli_identity import inspect_identity

snapshot = inspect_identity(container="container-kafka", bootstrap="localhost:9092",
                            topic="wikipedia.recentchange.raw", expected_cluster="<cluster-id>",
                            expected_topic_id="<topic-id>", expected_partitions=(0, 1, 2))
```

Hai lần đọc không chứng minh broker/topic không đổi giữa các lệnh; Docker daemon,
container, endpoint và giá trị pin do operator cung cấp chưa được xác thực bởi helper.
Kết quả luôn có `race_free=False`, `cutover_allowed=False`, không thay offset hoặc `T_x`.

### Snapshot SQLite dùng để chuyển lịch sử

`history_eks_snapshot` tạo bản sao canonical SQLite nhất quán bằng online backup,
bao gồm các giao dịch đã ghi WAL. Nguồn được mở read-only; đích phải chưa tồn tại
và thư mục cha phải có sẵn. Công cụ kiểm tra identity/schema, `quick_check`, wiki
và mốc, giữ nguyên fence/conflict rồi in JSON gồm SHA-256, size và trạng thái snapshot.
Một read transaction được giữ trong lúc backup để writer tiếp tục commit mà không
làm backup khởi động lại. Mặc định dừng backup sau 600 giây hoặc WAL nguồn tăng
hơn 1 GiB; `--timeout-seconds` và `--max-wal-growth-bytes` điều chỉnh hai ngưỡng.
Kiểm tra diễn ra giữa các bước sao chép; timeout không bao gồm `quick_check` và
SHA-256 sau backup. Theo dõi dung lượng đĩa trong lúc chạy; nếu vượt ngưỡng không
công bố file đích. Snapshot dùng journal mode DELETE, không cần WAL khi mount read-only.
Thêm `--require-unfenced` nếu bản snapshot cần phục vụ API: công cụ kiểm fence và
conflict trong cùng read transaction được ghim, và dừng trước copy nếu có. Nếu
writer tạo fence sau thời điểm ghim, snapshot vẫn phản ánh thời điểm trước đó;
đây là bản đọc cố định, không chứng minh trạng thái hiện tại hoặc cho phép cutover.
Để chờ trong cùng connection, thêm `--wait-unfenced-seconds <giây>` cùng
`--require-unfenced`: mỗi lần còn fence sẽ rollback và chờ tối đa 50 ms trước
khi đọc lại. Conflict vẫn báo lỗi ngay; hết thời gian chờ không tạo bản đích.
Thời gian chờ này độc lập với `--timeout-seconds` cho quá trình backup.

```powershell
python -m ingestion.collector.app.history_eks_snapshot <canonical.sqlite> <snapshot-moi.sqlite> --wiki enwiki
python -m pytest ingestion/collector/tests/test_history_eks_snapshot.py -q
```

JSON luôn ghi `cutover_proven: false`: backup chỉ nhất quán đối với một database,
không chứng minh worker/stage ở cùng thời điểm, request cũ đã dừng hay có thể gỡ fence.
Không lưu bản snapshot, dữ liệu định danh hoặc credentials vào repo. Việc chuyển S3,
đối chiếu checksum sau transfer và chọn API chưa được công cụ này thực hiện.

`history_eks_transfer` tạo và xác minh manifest SHA-256 cho layout cố định
`publication/{_manifest.json,counts.parquet,revisions.parquet,observations.parquet}`,
`page-index.sqlite`, `canonical.sqlite`. Tạo manifest bằng lệnh `build <root> --wiki
<wiki> --version <sha256>` và giữ SHA-256 của **JSON canonical** được in ra qua kênh tin
cậy; lệnh `verify <root> <manifest.json> --expected-sha256 <digest> --expected-wiki
<wiki> --expected-version <version>` kiểm tra danh tính theo cấu hình độc lập và từng file.
Manifest chỉ xác minh byte truyền đi, không xác minh publication/index, chứng nhận
coverage hoặc cho phép cutover; vẫn cần `verify_publication`, đối chiếu version/index,
fence và các điều kiện producer/consumer. Công cụ không upload hay mount S3/EBS.
Chỉ upload/download đúng sáu đường dẫn allowlist và manifest, không đồng bộ đệ quy root.
Root và thư mục cha phải thuộc môi trường tin cậy, không thay đổi trong khi kiểm tra;
verify cả trước lẫn sau transfer và kiểm tra ngữ nghĩa tại API trước khi promote.
Khi triển khai S3, pin `VersionId` và kiểm tra SHA-256 từng object; S3 versioning
riêng không bảo đảm object bất biến hoặc xác thực phiên bản được chọn.

`history_eks_s3` là helper truyền có kiểm soát; cài dependency bằng
`pip install -r ingestion/collector/requirements-eks-transfer.txt`. Uploader chủ động
đẩy sáu tệp allowlist vào prefix mới rồi chạy `pin` với `--root`, `--manifest`,
`--bucket`, `--prefix`, `--expected-sha256`, `--expected-wiki`, `--expected-version`.
Lệnh đọc từng phiên bản S3 để đối chiếu SHA-256, kiểm tra lại root và in receipt chứa
VersionId; không tự upload hay publish marker trên S3. Quyền uploader cần đọc trạng
thái versioning và head/get object. Sau đó chuyển manifest và receipt qua kênh tin cậy.

Pod dùng `python -m ingestion.collector.app.history_eks_s3 download --destination
<thu-muc-moi> --manifest <manifest.json> --receipt <receipt.json> --bucket <bucket>
--prefix <prefix> --expected-sha256 <digest> --expected-wiki <wiki> --expected-version
<version>`; chỉ cần quyền đọc object theo VersionId. Thư mục đích phải chưa tồn tại;
thất bại để lại staging dở **không có** `_TRANSFER_VERIFIED`, lần retry dùng đường dẫn
mới. Marker này chỉ xác nhận byte, chưa cho phép API sử dụng hoặc chứng nhận coverage;
phải kiểm semantic publication/index/snapshot và giữ fence trước khi promote.

### Coordinator PostgreSQL thử nghiệm

Policy 2 có schema opt-in phiên bản 3 trong `history_pg_monotonic.py`: chỉ khởi
tạo schema mới, từ chối schema legacy thay vì nâng cấp âm thầm. Guard hiện chặn
mọi thay đổi T_x trực tiếp và xóa state. Committer thử nghiệm chỉ tiến T_x trong
schema shadow; chưa nối worker LIVE hoặc cho phép tiến T_x trên canonical thật.
`grant_readonly` chỉ cấp quyền gọi
hàm đọc số revision quan sát cho một role chuyên dụng, không cấp quyền đọc bảng
trực tiếp, offset cách ly hoặc quyền ghi. Hàm giữ khóa state trong transaction và
từ chối khi có fence, conflict hoặc issue; không suy ra coverage. Khi restore phải
giữ ACL và kiểm lại schema; không dùng `pg_restore --no-acl`. Operator quản lý
role/credential và giới hạn quyền owner riêng. Reader này chưa nối vào API LIVE.
`record_pre_frontier_issue` ghi riêng bằng chứng conflict hoặc gián đoạn trước
T_x, vô hiệu lease/job cũ và ghi fence cùng transaction mà không lùi mốc. Nhãn
nguồn do caller cung cấp không tự chứng minh bằng chứng; method này chưa nối vào
collector thật và không gỡ fence. `observe_late_revision` thử nghiệm hợp nhất một
revision trước T_x và lưu observation, correction và fence cùng transaction; một
revision trùng không tăng lại số đếm, conflict giữ canonical cũ và bằng chứng.
Source label do caller cung cấp không chứng thực Kafka/Wikimedia; chưa cấp quyền
ghi hay nối method này với LIVE cho tới khi có provenance và checkpoint phù hợp.
`record_observed_gap` và `prepare_observed_gap` chỉ thử ghi observation gián đoạn
đã đóng và chia job trong phạm vi đó, không trước T_x; fence và job được ghi cùng
transaction. Worker kiểm tra lại biên fence lúc nhận job và lưu trang. Observation
do caller cung cấp chưa được xác thực, không phải quyền gọi RecentChanges hay bằng
chứng cho phép tiến T_x. Chưa nối collector, dispatcher, API hoặc worker LIVE.
Nếu gap giao phần scope trước T_x, hệ thống ghi issue và fence thay vì lùi mốc;
reader từ chối gap cũ ngay cả khi issue bị thiếu. Chưa có cơ chế kết thúc issue an toàn.
`import_collector_gaps` thử nghiệm đọc `read_observed_gaps` từ SQLite collector,
ghim identity theo wiki và từ chối nếu gap đã nhập thay đổi hoặc biến mất; nếu có
gap đang mở thì trả lỗi và chưa nhập snapshot đó. Identity không chứng thực file,
liveness hoặc nguồn, nên adapter chưa nối runtime hay cấp phép tiến T_x.

`migrate_sqlite(..., policy2=True)` chỉ dùng với schema 3 cô lập: dữ liệu import
và fence trong một transaction, offset từ SQLite được lưu ở `offsets_quarantine`,
không tạo checkpoint Kafka EKS. Nếu SQLite có bảng gap của collector, migration
giữ các gap đã đóng và đối chiếu số dòng/hash; gap đang mở được lưu làm bằng chứng
cách ly, không suy ra biên kết thúc và giữ fence. Gap trước T_x giữ issue/fence.
Import không chứng minh writer nguồn đã dừng hay
cho phép cutover. Migration lưu block, operator gap, retired fence, page ID
conflict/audit và mốc đồng bộ gap vào `policy2_legacy_evidence`, xác minh số dòng/hash
và giữ fence; các bản ghi này chưa được tự động thực thi hay giải quyết. Bảng policy 2
không nhận diện được làm migration rollback; không xóa state để vượt kiểm tra.
Schema 2 và API reader legacy vẫn dùng đường cũ; reader v1 từ
chối schema 3. Chưa áp dụng migration vào dữ liệu EKS thật.

`ingestion.collector.app.history_pg_jobs.Coordinator` mới chỉ tạo schema, hàng đợi job,
fence, lease, checkpoint trang và dấu conflict trong PostgreSQL; chưa được nối với worker
LIVE, fetch RecentChanges hay committer canonical, và **không tự tiến T_x**. Cài dependency
riêng `python -m pip install -r ingestion/collector/requirements-continuity-pg.txt`. Kiểm thử
trên database PostgreSQL cô lập với `WIKIPULSE_TEST_PG_DSN` trỏ tới database thử nghiệm,
sau đó chạy `python -m pytest ingestion/collector/tests/test_history_pg_jobs.py -q`. Không
đặt DSN thật trong repo hoặc output. Test tạo schema ngẫu nhiên và chỉ dọn schema của test.
Dispatcher PostgreSQL mới là prototype callback thử nghiệm với marker và receipt trang;
chưa có HTTP thực, network policy, phân quyền DB hay xác minh process cũ đã dừng. Không dùng
batch `closed` làm bằng chứng cho phép tiến T_x; committer vẫn từ chối commit. Chưa có replan
an toàn sau rewind hay recovery khi dispatcher mất giữa request.
`history_pg_kafka.KafkaWriter` hiện từ chối mọi batch: chưa có bằng chứng xử lý đầy đủ
record Kafka. Không dùng checkpoint local làm checkpoint Kafka AWS; kết nối consumer vào
runtime, phân quyền PG và đối chiếu loại edit/new giữa SSE và RC còn cần hoàn thiện trước cutover.
`Policy2KafkaStore` và `Policy2KafkaConsumer` là đường thử cô lập: khởi tạo checkpoint
tường minh, poll record gốc, kiểm offset liên tiếp/retention và identity, sau đó ghi
revision và checkpoint cùng transaction. Dữ liệu không hợp lệ giữ checkpoint; conflict
giữ evidence, revision trễ trước T_x tạo fence. Trên Linux, `KafkaAdminIdentityProbe`
đọc cluster ID, topic ID và partitions từ broker hai lần rồi so với baseline do operator
ghim; Windows bị từ chối vì wheel đã thử cắt UUID topic. Probe không chứng thực broker,
không loại trừ race metadata và chưa có phân quyền hoặc entrypoint vận hành;
không sử dụng đường này để cutover hay tiến T_x. Bảng checkpoint mới cần được đưa vào
backup và kế hoạch migration schema trước khi sử dụng với state thật.
Dependency được pin tại `ingestion/collector/requirements-continuity-pg.txt`; build image
thử bằng `docker build -f ingestion/collector/Dockerfile.continuity -t wikipulse-continuity-p3-local:check ingestion/collector`.
Test probe Linux với broker tổng hợp riêng: đặt `WIKIPULSE_TEST_ADMIN_BROKER=localhost:9092`
trong container cùng network với broker thử, rồi chạy
`python -m pytest ingestion/collector/tests/test_history_kafka_admin_identity.py -q`.
`read_current_ack_snapshot` đọc ACK, trạng thái kết nối, Gap đóng và Gap đang mở từ một
snapshot ledger SQLite; `import_collector_ack` giữ chúng trong một transaction PostgreSQL,
từ chối evidence biến mất hoặc marker/epoch lùi. Các dữ liệu này chỉ là quan sát, chưa
chứng thực liveness hay cho phép tiến T_x; chưa nối vào collector EKS đang phục vụ.
Test Kafka thật nhưng dữ liệu tổng hợp cần PostgreSQL và broker cô lập tại localhost:
`WIKIPULSE_TEST_PG_DSN` trỏ database thử `wikipulse_test`, `WIKIPULSE_TEST_KAFKA` là
`127.0.0.1:29092`; chạy `python -m pytest ingestion/collector/tests/test_history_pg_policy2_kafka.py -q`.
Test kiểm tên/port container broker thử và chỉ gửi vào topic `wikipulse-synthetic-policy2`.

Runner `python -m ingestion.collector.app.history_pg_kafka_shadow_run` yêu cầu `--shadow`,
`--schema wp_shadow_<tên>`, `--wiki`, `--kafka-bootstrap`, `--instance`, `--cluster-id`,
`--topic-id`, `--topic` và `--partitions`. `HISTORY_PG_DSN` cấp kết nối qua môi trường;
schema và checkpoint phải được chuẩn bị trước. `--once` chỉ poll một lần. Runner dùng cùng
bootstrap cho Admin và consumer, từ chối checkpoint khác identity và không tự seed, tiến T_x
hay cấp phép cutover. Đây là công cụ shadow, không nhắm canonical production.

Job mẫu [`eks/policy2-kafka-shadow-job.yaml`](eks/policy2-kafka-shadow-job.yaml) kiểm tra
image trong EKS bằng PostgreSQL tạm chỉ lắng nghe localhost; database và schema thử bị xóa
khi pod kết thúc. Trước khi tạo job cần thay `SHADOW_IMAGE_DIGEST`,
`SHADOW_CLUSTER_ID_VALUE`, `SHADOW_TOPIC_ID_VALUE` bằng digest/identity đã đối chiếu và
đặt tên job mới. Chạy `kubectl create --dry-run=server -f <manifest>` trước khi tạo job,
đọc log container `shadow` và kiểm tra workload LIVE. Job đọc Kafka LIVE nhưng khởi tạo
checkpoint tại end offset và `T_x` giả; số record không chứng minh coverage hay continuity.
Khi `SHADOW_ADVANCE_TEST=1`, job tạo thêm ACK và Gap giả để kiểm thử backlog,
biên Gap và phép tiến T_x trong schema tạm. Các tín hiệu giả này không chứng thực
collector LIVE và không cho phép cutover. Kiểm thử committer PostgreSQL cô lập:
`python -m pytest ingestion/collector/tests/test_history_pg_shadow_advance.py -q`
với `WIKIPULSE_TEST_PG_DSN` trỏ tới database thử.

Canary opt-in `test_history_pg_real_ack_canary.py` dùng Wikimedia SSE thật, tạo
topic Kafka thử một partition và đối chiếu ACK collector với checkpoint PostgreSQL
trước khi thử tiến T_x trong schema shadow. Test chỉ nhận broker loopback có cluster
ID của lab và database `host.docker.internal:25433/wikipulse_test`; chạy trong image
Linux, cùng network với container Kafka lab. Ví dụ PowerShell, sau khi khởi động hai
container lab và build image `wikipulse-continuity-p3-local:check`:

```powershell
$testPath = (Resolve-Path ingestion/collector/tests/test_history_pg_real_ack_canary.py).Path
docker run --rm --network container:wikipulse-policy2-kafka-test `
  --mount "type=bind,source=$testPath,target=/tmp/test_history_pg_real_ack_canary.py,readonly" `
  -e PYTHONDONTWRITEBYTECODE=1 -e WIKIPULSE_REAL_ACK_CANARY=1 `
  -e WIKIPULSE_TEST_PG_DSN=postgresql://postgres:synthetic-local-test@host.docker.internal:25433/wikipulse_test `
  wikipulse-continuity-p3-local:check python -m unittest discover -s /tmp -p test_history_pg_real_ack_canary.py -v
```

Topic có retention 10 phút, không tự xóa chỉ dựa vào tên. Dữ liệu và ACK là thật
trong lab, nhưng nguồn và checkpoint của collector production EKS vẫn chưa được
kết nối hoặc chứng thực; bài này không cho phép cutover.

Canary phục hồi EKS dùng hai manifest `eks/policy2-recovery-shadow-pvc.yaml` và
`eks/policy2-recovery-shadow-job.yaml`. PVC 1 GiB dùng StorageClass `gp3-wikipulse`
với chính sách `Retain` nên tiếp tục phát sinh chi phí cho tới khi được dọn theo
quy trình AWS. Nó chỉ chứa PostgreSQL lab và ledger collector riêng, không dùng PVC
demo. Job `seed` tạo một topic canary một partition có retention 10 phút, đọc SSE
thật và ghi ACK cùng T_x giả; job `verify` dùng lại PVC, kiểm topic ID, ledger và
T_x, rồi ghi ACK ở kết nối mới. Khi kết nối đang hoạt động, canary nhập snapshot
ACK vào PostgreSQL shadow và đối chiếu epoch/offset; snapshot không chứng minh
collector còn hoạt động sau khi job dừng. Chỉ chạy `verify` sau khi `seed` đã kết thúc;
`verify` cũng chạy consumer canary cho enwiki và viwiki tới offset ACK cố định,
giữ checkpoint trên PVC và xác nhận T_x giả đứng yên khi không có bằng chứng nối
liên tục. Lần khởi tạo checkpoint chỉ chấp nhận topic còn dữ liệu từ offset 0;
nếu Kafka đã xóa phần đầu, bài thử dừng thay vì bỏ qua dữ liệu.
Thay `SHADOW_IMAGE_DIGEST`, `SHADOW_PHASE_VALUE` (`seed` hoặc `verify`) và
`SHADOW_CLUSTER_ID_VALUE` trong bản manifest được render, đặt tên Job khác nhau,
server dry-run trước khi tạo. Đọc log `shadow`, kiểm PVC và workload LIVE sau mỗi
lượt. Topic không tự xóa, và bài này không cấp phép cutover hoặc chứng minh dữ liệu
đầy đủ; đừng dùng PVC, database hay topic canary làm dữ liệu phục vụ.

Chỉ trong lab, có thể đặt `SHADOW_PHASE_VALUE=crash` sau `seed`: sau khi ghi ACK
và checkpoint, tiến trình cố ý thoát mã 73 mà không shutdown collector; Job Failed
là kết quả mong đợi. Sau khi pod kết thúc, chạy Job `verify` mới trên cùng PVC.
Restart xác nhận state còn nguyên và T_x không lùi; thời điểm mất kết nối trước
crash không được tự suy ra, nên bài này không tự tạo Gap cho khoảng chưa biết.

`SHADOW_PHASE_VALUE=gap` thử bù Gap đã đóng do collector canary ghi nhận, sau
khi Gap kết thúc ít nhất 120 giây. Job sao chép state canary sang schema shadow
riêng cho từng wiki, đặt T_x giả tại đầu Gap, đọc RecentChanges trong khoảng tối
đa 5 phút rồi kiểm ACK, hợp nhất và commit. Schema thử được giữ trên PVC để đối
chiếu; một khoảng không có revision vẫn là kết quả hợp lệ, không chứng minh dữ
liệu nguồn đầy đủ. Không chạy job này đồng thời với job khác dùng cùng PVC.

Để thử tiếp tục sau restart, chạy lần lượt `gap-seed` rồi `gap-resume`: lượt đầu
bù nửa khoảng, lưu schema và T_x thử trong PostgreSQL trên PVC; lượt sau đọc lại state đó và bù
phần còn lại. Chạy lại `gap-resume` sau khi hoàn tất trả `already_complete`.
Dispatcher chỉ bàn giao khi không còn batch mở hoặc request đang chạy, và giữ
thời điểm gọi nguồn tiếp theo khi tiến trình mới đăng ký. Commit T_x, tiến độ
và bàn giao được ghi cùng transaction. Nếu crash giữa request hoặc trước khi có
tiến độ đầy đủ cho hai wiki, chưa có takeover tự động; giữ fence/state và kiểm
tra trước khi tiếp tục. Đây là test canary, không bật worker production.

`history_pg_shadow_gap.merge_shadow_gap` chỉ hợp nhất batch bù đã đóng vào schema
`wp_shadow_*`: kiểm tra Gap/fence, chuỗi trang, conflict, page ID và loại revision;
revision trùng Kafka không tăng lại số phút. Thao tác và dấu đã hợp nhất cùng một
transaction, chạy lại không đếm trùng. Hàm giữ nguyên T_x và fence; chưa hoàn tất
commit qua Gap. `commit_shadow_gap` ghim một mốc ACK cố định sau Gap, chờ
checkpoint Kafka xử lý đến mốc đó, sau đó kiểm tra lại batch và tiến T_x qua
phần Gap đã bù, tối đa 300 giây mỗi lần, ghi mốc đã xử lý và bỏ fence cùng
transaction. Reader shadow cho phép đọc phần đã bù và vẫn chặn khi bằng chứng
thiếu. Hai hàm chỉ dùng trong lab tin cậy; chưa xác thực nguồn/quyền hay dùng
trên canonical thật. Test:
`python -m pytest ingestion/collector/tests/test_history_pg_shadow_advance.py -q`
với `WIKIPULSE_TEST_PG_DSN` trỏ tới database thử.

`history_pg_source.RecentChangesPageClient` thử nghiệm đọc một trang RecentChanges, kiểm
settle và ngưỡng retention 29 ngày ở mỗi request, cursor và revision ID, chỉ trả trường
phục vụ đối soát. Client chưa có loop/takeover hay kết nối LIVE; callback phải chạy trong
dispatcher đã ghi fence/marker bền, không gọi trực tiếp như worker vận hành. Kiểm thử offline:
`python -m pytest ingestion/collector/tests/test_history_pg_source.py -q`; file integration
`test_history_pg_source_dispatcher.py` cần `WIKIPULSE_TEST_PG_DSN` cho PostgreSQL cô lập.
Phương thức `fetch_with_page_ids` chỉ dành cho adapter policy 2 đang phát triển: giữ
`page_id` dương hoặc null và không đổi output ba trường của `fetch` legacy. Dispatcher
schema 2 chưa nhận output bốn trường. `Policy2Dispatcher` nối client với stage thử nghiệm,
kiểm lại Gap và biên job trước request, lưu page ID, cursor và receipt trong transaction;
conflict chặn job. Stage của Gap sau T_x có thể hoàn tất độc lập trong khi Kafka xử lý;
đóng stage không tiến T_x. Chưa nối worker LIVE hay cho phép tiến T_x. Khi nâng cấp schema policy 2
thử nghiệm tạo trước stage page ID, dừng writer và sao lưu trước khi gọi tường minh
`upgrade_page_id_stage(db)` với kết nối PostgreSQL autocommit và `search_path` là schema
riêng. Observation cũ có page ID null; schema hỏng bị từ chối và rollback. Không dùng
thao tác thử này để nâng cấp dữ liệu EKS production.

`history_handover_guard.assess_handover` kiểm tra read-only các mốc nguồn/retention,
danh tính cluster/topic và offset từng partition từ bằng chứng do caller cung cấp.
`checks_passed` không xác minh nguồn bằng chứng hoặc quiescence; `handover_proven` và
`cutover_allowed` luôn false. Chưa nối vào worker hay committer. Kiểm thử:
`python -m pytest ingestion/collector/tests/test_history_handover_guard.py -q`.


CLI `ingestion.collector.app.history_continuity_run` dùng canonical store mới và state riêng;
không đổi collector LIVE, Spark, publication hay checkpoint đang chạy. Mỗi wiki chỉ có một
process writer. API mở cùng canonical SQLite với `readonly=True` được phép chạy đồng thời.
Mặc định lưu tại `E:/data/wikipulse/continuity/<wiki>/canonical.sqlite` và
`E:/data/wikipulse/continuity/<wiki>/worker/worker.sqlite`; các trang RC lưu cùng thư mục worker.
`--data-root` đổi thư mục cha của hai wiki để kiểm thử cô lập.

`--drain` là chế độ opt-in để hoàn tất interval RC đang pending, sau đó không tạo
interval mới nhưng tiếp tục đọc Kafka. Log `drain_ready` chỉ là trạng thái tại
thời điểm kiểm tra; Kafka có thể làm phát sinh fence/conflict và log chuyển sang
`drain_blocked`. Không coi log này là bằng chứng writer đã dừng hay được phép
upgrade/cutover: phải dừng và khóa writer đúng quy trình rồi kiểm lại canonical,
pending, blocked và stage. Nếu pending cũ không còn khớp frontier, chế độ này
giữ nguyên state và báo blocked. Không kết hợp `--drain` với `--once`, bootstrap
hoặc reuse bridge; thoát drain bằng cách khởi động lại runner không có flag.
Một revision Kafka đến muộn không conflict có thể làm T_x lùi mà vẫn thỏa
`drain_ready`; log không ghim generation hay Kafka offset. Khi cần nâng cấp,
phải kiểm lại T_x, generation và từng offset sau khi khóa writer.

Worker có prototype attempt ID riêng chỉ qua constructor `attempt_ids=True`, chưa
nối CLI và không dùng trên LIVE. Prototype dùng worker schema 5, lưu attempt
cùng pending và tách stage mỗi lần tạo pending; từ chối pending legacy, fence
hoặc conflict khi chuyển mode. Worker cũ từ chối schema 5, nhưng canonical vẫn
là schema 2 và guard này không chứng minh mọi writer cũ đã dừng. Cần review,
backup và fencing writer/reader trước khi tính đến rollout; mode mặc định hiện
vẫn có regression stage reuse đang được theo dõi.

`history_continuity_v2_store.Policy2Store` là prototype SQLite schema 3 tách
khỏi runtime v1, chỉ thử dữ liệu synthetic. Nó kiểm giao dịch offset/revision,
ghi invalidation cho revision đến muộn mà giữ T_x, và chặn đọc khi conflict;
chưa xác thực Kafka identity/retention, marker ACK, nguồn hoặc migration. Không
nối API, runner hay dùng LIVE. Test: `python -m pytest
ingestion/collector/tests/test_history_continuity_v2_store.py -q`.
Store yêu cầu mỗi revision có wiki đúng và `event_type`; adapter Kafka v1 chưa
truyền event_type nên chưa thể kết nối trực tiếp. Invalidation chưa được xử lý
hoặc xóa, vì vậy `snapshot` và `observed_count` từ chối trong trạng thái này.
Riêng `read_observed` đọc trực tiếp revision cùng snapshot T_x/generation và
số invalidation, không đọc cache và không kết luận coverage; conflict vẫn chặn.
Trong dispatch schema 11, cả ba reader đều chặn khi còn source gap, job, flight
hoặc attempt bị đình chỉ, kể cả khi conflict chưa kịp ghi bền.
Schema mới có index thời gian; `read_observed` dùng connection read-only riêng
và budget 5 giây, quá hạn báo lỗi thay vì trả kết quả thiếu. Đây là giới hạn
prototype, chưa benchmark bộ enwiki đầy đủ; schema thử cũ thiếu index bị từ chối.
Reader kiểm token identity, wiki, schema và index trong snapshot. Token không
phải chữ ký: actor có quyền ghi có thể sao chép token vào file khác; storage
phải được bảo vệ khỏi writer không tin cậy, không dùng token làm proof nguồn.
Prototype lưu thời gian bằng integer microsecond từ epoch UTC hoặc nhận datetime
có timezone; từ chối float và không cắt cụt T_x. Contract repair phải giữ chính
xác biên `[start,end)` và không bù phía trước T_x; chưa có repair với proof nguồn thật.
Worker policy 2 và `FixtureProvider` hiện chỉ dành thử nghiệm: fixture schema 4
giữ gap/job/receipt và canonical trong cùng SQLite, nguồn giả lập không phải bằng
chứng xác thực Wikimedia/Kafka. Worker mặc định không có provider và không gọi
nguồn; không có CLI hay cấu hình LIVE. Stage SQLite riêng được ghim read transaction
khi commit nhưng chưa chứng minh stale writer hoặc trust xuyên hai database.
`DispatchGate` schema 11 là primitive tách biệt: adapter evidence mặc định không có,
marker in-flight giữ bền trước một page; `finish_page` chỉ ghi stage/receipt/cursor
và xóa marker cùng transaction khi có page evidence, không tiến T_x. `commit_job`
thử nghiệm kiểm page chain và completion evidence trước transaction canonical;
không có evidence adapter nguồn thực, không dùng với LIVE. Mọi evidence
được cấp bởi test chỉ là giả lập, không chứng minh provenance hoặc cutover.
`Policy2Worker` có đường thử opt-in nhận `DispatchGate` và `PageAdapter` abstract:
reserve trước fetch, không giữ SQLite transaction trong fetch, rồi finish/commit
theo CAS. Không bật CLI hay runtime LIVE; timeout
giữ marker và chưa có cơ chế tự recovery. Clock gate được đọc lại sau verify
trước khi xóa flight; nguồn proof thực vẫn chưa có.
Nếu chưa có job, `plan_gap` thử tạo một job ≤300 giây từ evidence nguồn; không
có adapter thì không tạo. Schema 11 chưa nối Kafka writer/late event; không suy
ra integration test gap giả lập đã nghiệm thu Kafka hay nguồn thật.
Recovery flight chỉ chuyển sang attempt đình chỉ sau stopped evidence ràng buộc
token/epoch/source và flight; không tự retry hay xóa fence. Verifier stopped thật
chưa tồn tại, không suy request đã dừng chỉ vì timeout hoặc lease hết.
Replan thử nghiệm cần evidence riêng, tạo attempt mới và giữ page cũ; commit mới
chặn nếu một revision từng quan sát ở attempt cũ bị thiếu hoặc khác. Verifier
replan thật và fencing writer cũ chưa có, không dùng trên LIVE.
Sau reconnect, evidence mới phải ràng epoch cũ và mới, cùng source identity,
gap không thu hẹp, T_x và retention; token cũ không được hoàn tất flight mới.
Ngay trước fetch worker lấy lại evidence và kiểm state/job/flight/lease trong
snapshot, rồi kết thúc transaction. Nguồn bên ngoài vẫn có thể đổi sau bước này
trước HTTP; không coi kiểm tra đó là atomic với nguồn hoặc proof liveness.

`history_continuity_v2_recentchanges.RecentChangesPage` là page adapter opt-in,
chỉ đọc một trang `edit|new` từ Wikimedia cho `enwiki` hoặc `viwiki`. Caller cung cấp
session, `api_lock` trỏ tới cùng `<api-lock-dir>/.wikipulse-wikimedia-api` của các
worker/bridge khác và chủ động truyền cursor cho trang tiếp theo. Khóa là advisory
lock dùng chung trên filesystem, không điều phối các máy không chia sẻ khóa. Request
có timeout, không theo redirect và áp dụng cooldown chung. Start/end là integer
microsecond UTC, khoảng `[start,end)` dài tối đa 300 giây, nằm trong 29 ngày gần
nhất và không vượt thời gian hiện tại. Timestamp revision của MediaWiki có độ phân
giải giây: `rcstart` là giây đầu tiên >= start và `rcend` là giây cuối < end. Không
query trước start hay làm tròn `T_x`; khoảng không chứa giây nào trả rỗng mà không
gọi HTTP. Kiểm tra response vẫn theo biên microsecond gốc. Tham khảo
[MediaWiki revision timestamp](https://www.mediawiki.org/wiki/Manual:Revision_table#rev_timestamp).
Thiếu hoặc `null` page ID được trả là `None`;
page ID có giá trị nhưng sai kiểu, bằng 0 hoặc âm bị từ chối. Cursor, schema và lỗi
nguồn được kiểm tra fail-closed. Kết quả chỉ là những revision quan sát được: adapter
không phát evidence/completion proof, không tự cập nhật `T_x` và chưa nối runtime LIVE.
RecentChanges có thể bổ sung sự kiện lệch thứ tự; hết cursor không chứng minh coverage.
Kiểm thử offline: `python -m pytest ingestion/collector/tests/test_history_continuity_v2_recentchanges.py -q`.

Bootstrap bắt buộc explicit `--bootstrap` và `--source-audit` với audit PASS theo wiki,
với các file snapshot `.sqlite` hoặc glob local được
đặt trong dấu nháy; CLI tự expand, sắp xếp, loại đường dẫn trùng. Có thể lặp `--bootstrap`.
`--scope-start` và `--tx` là timestamp có timezone, chuẩn hóa UTC; store kiểm provenance,
phạm vi liên tục và nhập nguồn read-only trong một transaction. Không suy scope từ tên file,
không nạp lại bootstrap khi restart. Bootstrap trên wiki đã có state trả lỗi và giữ state.

Ví dụ bootstrap **viwiki**, với snapshot đã kiểm cho tháng 10 và bridge đã có sẵn:

```powershell
.\.venv\Scripts\python.exe -m ingestion.collector.app.history_continuity_run `
  --wiki viwiki `
  --bootstrap 'E:/data/wikipulse/history-staging/viwiki-1month-snapshot-202610-v2.sqlite' `
  --scope-start 2026-10-01T00:00:00Z --tx 2026-11-01T00:00:00Z `
  --bridge-path E:/data/wikipulse/recentchanges-bridge/viwiki-20261101-20261126.sqlite `
  --source-audit artifacts/acceptance-20261128/viwiki-audit.json `
  --bridge-audit artifacts/acceptance-20261128/bridge-audit.json `
  --api-lock-dir E:/data/wikipulse/recentchanges-bridge --once
```

Bridge tương ứng **enwiki** là
`E:/data/wikipulse/recentchanges-bridge/enwiki-20261101-20261126.sqlite`;
bootstrap dùng các snapshot enwiki đã kiểm, với scope thực sự được các file phủ liên tục.
Đường dẫn trên là cấu hình bàn giao, không chứng nhận trạng thái hiện tại của các file thật.
Gate reuse đọc nhất quán `run` bằng SQLite `mode=ro`, không mở `Bridge` writer trên nguồn:
đúng wiki, đúng một run `id=1`, `complete=1`, `missing=0`, `start < end`, `start <= T_x`,
`end <= now UTC`; audit PASS độc lập khớp pagination, số dòng, phạm vi và logical SHA-256.
Bootstrap đối chiếu staging SHA-256, số dòng và provenance theo source audit trước khi commit.
Mỗi revision stream phải đúng wiki, loại `edit|new`, ID dương và
timestamp trong `[run.start,run.end)`. Nguồn đã nằm trước hoặc bằng frontier trả
`bridge_current`; nguồn còn mới commit `[T_x,run.end)` cùng canonical rows. Chỉ store
commit thành công mới tiến frontier. Lỗi thiếu ID/không complete/gap/conflict không tự gán
full và không chuyển sang gọi lại toàn khoảng RC. Reuse cùng bridge sau restart là an toàn.

Với bridge hợp lệ kết thúc `2026-11-26T09:33:16Z`, reuse bỏ qua việc tải lại 25 ngày từ
snapshot `T_x=2026-11-01T00:00:00Z`. Worker chỉ fetch RC từ frontier mới trừ overlap.
Cutoff bảo thủ 29 ngày của query bắt đầu Nov 1 là `2026-11-30T00:00:00Z`; overlap 5 phút
có thể chạm cutoff sớm hơn 5 phút. Ngoài retention trả `snapshot_required`, không tự dùng
nguồn thiếu làm full. Nên reuse trước khi chạy catch-up từ snapshot cũ.

Sau bootstrap/reuse, chạy liên tục bằng lệnh riêng, bỏ cả ba flag bootstrap và bridge:

```powershell
.\.venv\Scripts\python.exe -m ingestion.collector.app.history_continuity_run `
  --wiki viwiki --api-lock-dir E:/data/wikipulse/recentchanges-bridge `
  --kafka-bootstrap localhost:19092 --topic wikipedia.recentchange.raw `
  --poll-seconds 60
```

Đổi `--wiki enwiki` cho process còn lại. Hai wiki dùng chung `--api-lock-dir` với worker/
bridge khác; một process giữ lock API trong mỗi request và lưu cooldown 12 giây sau trang
thành công. Lỗi nguồn/429/maxlag có backoff bền vững, tôn trọng Retry-After. Không chạy
continuity writer thứ hai cùng wiki kể cả để probe; dùng reader read-only để xem state.

`--once` thực hiện một lần reuse bridge, hoặc tối đa một trang RC nếu không có bridge;
pagination còn lại trả `pending` và giữ cursor. Chạy liên tục xử lý trang tiếp/interval tiếp
ngay khi được phép, không ngủ poll 60 giây mỗi trang. Sau interval thành công khi đã sát
hiện tại, worker chờ `--poll-seconds` trước interval kế tiếp nhưng vẫn poll Kafka; nếu Kafka
làm lùi `T_x`, worker hủy chờ và đối soát ngay. Retry dùng deadline đã lưu. Mặc định cửa sổ 5 phút,
overlap 5 phút, settle 2 phút. `ContinuityConflict` được báo `reconciliation`: late mới có
thể đã persist correction và rewind; worker lấy lại frontier bền vững trước lượt sau.
Conflict chưa giải quyết không được tiến full; không tự xóa conflict hay sửa nguồn.

Canonical schema v2 đặt hàng rào bền vững trước khi đọc RecentChanges hoặc bridge.
Reader continuity trả 503 trong khi khoảng đang xử lý, retry, hoặc chờ đối soát; chỉ
transaction ghi hoàn tất mới gỡ hàng rào và tiến `T_x`. Khi nâng cấp một state v1,
phải dừng writer v1 trước, giữ nguyên state và kiểm tra các pending cũ; không chạy
writer v1 song song với v2. Reader cũ không hiểu fence, cần được thay bằng reader v2
trước khi phục vụ lại state đã chuyển đổi. Các endpoint LIVE khác không phụ thuộc fence.
Checkpoint RC pending từ v1 được giữ nguyên nhưng không dùng lại cursor: worker đọc lại
interval vào stage `tracked-v2`, rồi tiếp tục cursor v2 sau restart. Nếu interval đã
ngoài thời gian lưu RecentChanges thì cần snapshot phù hợp; không tự bỏ fence. Gate audit
mới chỉ áp dụng khi bootstrap/reuse được chạy với phiên bản mới, không tự xác nhận lại
những dữ liệu đã nhập từ trước khi gate tồn tại.

Kafka là tùy chọn, bật bằng `--kafka-bootstrap`; `--topic` mặc định
`wikipedia.recentchange.raw`. Adapter `KafkaContinuityConsumer` assign partition trực tiếp,
`group_id=None`, không commit group LIVE; offsets và revisions commit atomically trong
canonical SQLite. Khởi tạo mới bắt đầu ở Kafka end, restart dùng offset SQLite, mất retention
trả lỗi thay vì bỏ record. Khi khởi tạo, adapter kiểm retention của mọi partition trước khi
ghi checkpoint mới; partition đã lưu nhưng không có trong metadata sẽ làm adapter dừng.
Adapter kiểm lại toàn bộ tập checkpoint đã đọc và ghi checkpoint thiếu trong một
transaction SQLite. Điều này không xác thực danh tính broker/topic hoặc chứng minh metadata
partition không thay đổi sau lần lấy, nên vẫn cần kiểm tra broker và retention khi phục hồi.
Kafka được poll giữa mỗi bước catch-up và liên tục trong khi RC
waiting/retry theo deadline monotonic; mỗi poll tối đa 500 record, chờ Kafka tối đa 1 giây
(hoặc thời gian còn lại tới deadline RC). Khi có backlog, poll tiếp ngay; không ngủ RC
12–60 giây giữa hai batch Kafka và không gọi RC trước deadline. RC request/store commit
vẫn đồng bộ, nên có thể tạm chặn poll trong chính thao tác đó. Chỉ envelope LIVE được
consumer nhận; không chạy REPLAY demo cho continuity.

Canary nguồn có schema `/mediawiki/recentchange/1.0.1`, domain `canary`, stream
`mediawiki.recentchange` và không có các trường `wiki`/`type`/`revision` được đi qua
offset nhưng không tạo revision. Nhãn canary không bỏ qua kiểm tra revision thiếu
trường hoặc envelope không phải LIVE; pipeline raw/Spark vẫn xử lý như hiện tại.

Khi broker quảng bá `localhost` nhưng nhánh IPv6 `::1` không hoạt động, bật riêng cho client:

```powershell
.\.venv\Scripts\python.exe -m ingestion.collector.app.history_continuity_run `
  --wiki viwiki --api-lock-dir E:/data/wikipulse/recentchanges-bridge `
  --kafka-bootstrap 127.0.0.1:39092 --kafka-ipv4-loopback `
  --topic wikipedia.recentchange.raw --poll-seconds 60
```

`--kafka-ipv4-loopback` yêu cầu `--kafka-bootstrap`, dùng hook `kafka_client` của
kafka-python 2.1.2. Metadata view riêng của client ánh xạ đúng hostname `localhost` hoặc
`localhost.` (không phân biệt hoa thường) thành `127.0.0.1` cho cả bootstrap và leader sau
metadata refresh, giữ nguyên port. Không đổi hostname khác hoặc địa chỉ IPv6 tường minh;
không đổi resolver global, hosts, cấu hình broker hay metadata nguồn. Opt-in đặt
`request_timeout_ms=30000`, `api_version_auto_timeout_ms=2000`, giữ tự nhận API version.
Không bật flag thì giữ nguyên factory/config mặc định. Chỉ chạy một writer/wiki; process
đang chạy không tự nhận code/flag mới. Lệnh trên dành cho lần khởi chạy do operator quản lý.
Opt-in từ chối phiên bản kafka-python khác 2.1.2 trước khi tạo consumer; cần kiểm chứng lại
subclass khi nâng dependency. Chạy RC-only bằng lệnh liên tục bỏ `--kafka-bootstrap` và
`--kafka-ipv4-loopback`; worker không khởi tạo Kafka và không ghi offsets trong chế độ đó.

Log JSON chỉ chứa timestamp UTC, wiki, state, scope/frontier và counters của process
(`api_pages`, `bridge_rows`, `kafka_records`); không raw payload, username/IP, cursor hay
đường dẫn nguồn. Startup flush `starting` trước mở store, `worker_opening` trước mở worker,
`kafka_connecting` trước tạo consumer, `kafka_initializing` trước tra offsets, `kafka_ready`
sau initialize; `kafka_polling`/`kafka_polled` bao quanh poll đầu tiên và `bridge_reuse` hoặc
`rc_step` trước bước worker đầu tiên. Các log phase này không đọc store; lỗi ghi `phase`
và `error_class` (tên lớp), không ghi exception message. Chỉ log poll đầu để tránh spam.
Trong kafka-python 2.1.2, beginning/end offsets dùng `request_timeout_ms` (mặc định 305000 ms);
đây không phải hard wall-clock deadline vì DNS `getaddrinfo` chạy đồng bộ. Kafka metadata
cache có partition chưa chứng minh kết nối leader/ListOffsets đã xong. Timeout opt-in giới
hạn request/vòng lấy offsets, không phải hard deadline cho mọi DNS hay thao tác đồng bộ.
Exit 0: bước thành công/pending/wait/retry hoặc Ctrl+C sạch; exit 1: lỗi
I/O/source/store/Kafka, thiếu snapshot/ID hoặc reconciliation trong `--once`; exit 2: sai
tham số. Sau lỗi đọc log state và kiểm canonical bằng reader, giữ nguyên pending/source.

### Migration PostgreSQL cô lập đang phát triển

`history_pg_migration.migrate_sqlite(path, db, wiki=..., source_cluster=..., backup_dir=...)`
chụp SQLite bằng online backup, kể cả nội dung WAL, rồi nhập streaming vào PostgreSQL
trong một transaction. API này yêu cầu connection autocommit đã có schema identity do
`Coordinator.initialize()` tạo và wiki đích hoàn toàn trống. `source_cluster` gắn
offsets vào đúng cluster nguồn, không biến offsets local thành offsets AWS. `backup_dir`
chọn vị trí có đủ chỗ chứa bản sao SQLite; mặc định dùng thư mục temporary của máy.

Trước commit, tool đối chiếu số dòng và SHA-256 nội dung từng bảng nguồn/đích. Fence
nguồn được giữ; nếu nguồn chưa có fence, tool tạo fence bảo thủ và tăng generation,
không tự công bố T_x. Thiếu identity, dữ liệu đích, khác wiki hay hash lệch đều từ chối
và rollback. Kiểm hash xác nhận copy, không xác nhận coverage upstream. Snapshot online
chỉ là state tại thời điểm chụp; công cụ không dừng writer, không đồng bộ thay đổi sau
snapshot và không thực hiện cutover/rollback. Chưa dùng công cụ này trên dữ liệu thật
hoặc coi migration đã được nghiệm thu end-to-end.
Migration chỉ nhập canonical; chưa sao chép hoặc kiểm tra pending/blocked của worker hay
marker conflict trong stage RC. Không được xóa fence sau import trước khi kiểm và đối soát
các evidence đó. Khóa migration chỉ điều phối giữa các migrator cùng wiki, không ngăn writer
khác; target phải cô lập hoàn toàn trong lúc nhập và kiểm chứng trước khi mở reader.

Kiểm thử offline bằng fixture tổng hợp, không gọi LIVE/không chạy REPLAY:

```powershell
.\.venv\Scripts\python.exe -m pytest ingestion/collector/tests/test_history_continuity.py ingestion/collector/tests/test_history_continuity_worker.py ingestion/collector/tests/test_history_continuity_run.py ingestion/collector/tests/test_history_continuity_kafka.py ingestion/collector/tests/test_history_bridge.py ingestion/collector/tests/test_history_bridge_queue.py -q --basetemp .continuity-tests
```

Giới hạn contract: RC/bridge hiện chưa mang `page_id`, giữ null; `full` là continuity theo
policy, không nâng publication coverage cũ. Bootstrap/provenance do store kiểm, còn gate
bridge chỉ kiểm evidence hiện có trong SQLite, không xác minh nguồn ngoài. Plan liên quan:
[continuity worker](../../docs/plans/thanh-tx-continuity-worker.md).

Tùy chọn CLI `--recentchanges-page-ids` hiện bị từ chối trước khi mở canonical; worker
thử nghiệm page ID chỉ dùng qua Python trên bản sao cô lập. Worker schema v4 pin policy
rewind/metadata-only và từ chối đổi mode hoặc policy khi restart; schema v3 thử nghiệm cũ
không ghi policy nên bị từ chối, không tự migrate. Không bật khi còn pending legacy, không
dùng receipt bridge cũ và không tự reset worker, stage hoặc fence để chuyển chế độ.
Không dùng prototype trên dữ liệu LIVE trước khi có rollout và rollback được nghiệm thu.
Các dòng stage hiện chưa có receipt gắn từng trang nguồn: một stage bị sửa hợp lệ trước
khi worker mở lại có thể không bị phát hiện. Đọc header và rows cùng snapshot SQLite chỉ
tránh trộn hai trạng thái; không chứng minh provenance. Không bật tùy chọn trên dữ liệu thật
cho tới khi có gate nguồn bền vững và review producer/consumer.

Bridge thử nghiệm `Bridge(..., page_ids=True)` chỉ dùng cho stage cô lập với schema riêng;
worker và CLI mặc định vẫn dùng v1. Export từ nguồn bridge hiện ghi `page_id` null ngay cả
khi stage có cột này, vì audit v1 chưa xác thực giá trị ID; snapshot/LIVE không đổi. Receipt
v2 và cách dùng ID trong canonical/index chưa được triển khai hoặc nghiệm thu. Prototype
không tạo bằng chứng nguồn tin cậy và không được dùng để cập nhật T_x hay publication LIVE.

## Repair T_x trên Ohio

Chạy migration với tham số `<wiki> --invalid-record-recovery --common-recentchanges`
trong module `ingestion.collector.eks.frontier-migration` khi pod worker của wiki đã dừng.
Migration lưu các tác vụ repair kiểu cũ vào PostgreSQL. Bật `HISTORY_PG_FRONTIER_COMMON_RC=1`
trong container `repair`, cùng `HISTORY_PG_FRONTIER_RECOVERY=1`, rồi khởi động lại deployment.
Log `frontier_rc_committed` ghi một lần tiến T_x bằng RecentChanges. Log `fenced`
cần đối chiếu xung đột hoặc trạng thái chặn trong PostgreSQL.

Để quay lại phiên bản cũ, dừng worker, chạy migration mới với `<wiki> --archive-common`,
rồi khôi phục image repair và cấu hình trước đó. Receipt đã ghi và T_x được giữ lại.
Xem [plan BL-THANH-76](../../docs/plans/thanh-repair-recentchanges-chung.md).

## Thu thập LIVE

Collector nhận Wikimedia EventStreams SSE và gửi raw topic Kafka bằng envelope chung với replay. `PIPELINE_MODE=LIVE` là bắt buộc. Dữ liệu raw giữ payload nguồn và có thể chứa username/IP; không ghi payload hoặc SSE ID vào log.

Từ repo root, bật Docker Desktop và dùng một Compose project/run riêng. Ví dụ PowerShell (chọn project và cổng không trùng môi trường khác):

```powershell
$env:COMPOSE_PROJECT_NAME = 'wikipulse-live-demo'
$env:PIPELINE_MODE = 'LIVE'
$env:RUN_ID = 'live-demo'
docker compose --profile live up -d --build collector
docker compose --profile live logs --tail=100 collector
```

`PIPELINE_MODE`, `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_RAW_TOPIC`, `COLLECTOR_VERSION` và `WIKIMEDIA_STREAM_URL` được lấy từ môi trường. URL mặc định là Wikimedia recentchange; User-Agent mô tả có link repo. Collector dùng timeout kết nối 10 giây, đọc 60 giây, Kafka `acks=all`, tối đa 100 future chờ, poll ACK và ghi counters định kỳ 30 giây. HTTP 4xx trừ 408/429 là lỗi cấu hình/nguồn không tự phục hồi; 408/429, 5xx và lỗi kết nối được retry với backoff có jitter tối đa 60 giây.

Log `counters` gồm `received`, `published`, `publish_failed`, `parse_errors`, `reconnects`, `last_event_time`. `published` đếm ACK thành công trong tiền tố liên tiếp đã xử lý; trong khi có ACK ngoài thứ tự con số có thể trễ. `parse_errors` tính JSON sai hoặc không phải object; những payload này vẫn được gửi nguyên văn để downstream phân loại. Đây là số theo tiến trình, không phải số duy nhất hay thống kê toàn hệ thống.

Vị trí resume chỉ tiến sau ACK liên tiếp thành công; sự kiện sau ACK lỗi có thể được gửi lại. SSE ID được giữ opaque. Mặc định cursor chỉ ở bộ nhớ: restart tiến trình/container bắt đầu từ stream hiện tại. Muốn giữ cursor qua restart, bật `--checkpoint PATH` như bên dưới. Nếu nguồn không cung cấp ID phù hợp hoặc không còn lưu vị trí, resume không bảo đảm đầy đủ; không cam kết exactly-once, không mất/trùng hoặc coverage. Event cũ khi resume có thể bị watermark downstream loại.

SIGTERM/SIGINT ngừng nhận mới và đợi ACK/flush có giới hạn; lỗi chưa xác nhận được báo exit khác 0. Compose mặc định chỉ đợi 10 giây, nên dừng collector trước bằng `docker compose --profile live stop -t 100 collector`; sau đó `docker compose --profile live down` giữ volume. Chỉ xóa volume nếu đã xác định đúng project test và chủ động cần dọn.

Test không cần cluster:

```powershell
.\.venv\Scripts\python.exe -m pytest ingestion/collector/tests ingestion/tests replay/tests -q -m 'not integration'
```

## Checkpoint collector tùy chọn

Chạy local từ repo root, trỏ tới broker test của mình và giữ nguyên URL nguồn, bootstrap,
topic, `RUN_ID` khi restart:

```powershell
$env:PIPELINE_MODE = 'LIVE'
$env:RUN_ID = 'checkpoint-demo'
$env:KAFKA_BOOTSTRAP_SERVERS = '127.0.0.1:49092'
.\.venv\Scripts\python.exe -m ingestion.collector.app.main --checkpoint artifacts/collector-state/demo.sqlite
```

Đây là ví dụ opt-in, không tự bật cho container LIVE. File SQLite local phiên bản 1 chỉ chứa
fingerprint nguồn/đích/run, cursor opaque, thời điểm ACK/heartbeat và observations; không chứa
payload. Cursor vẫn là dữ liệu riêng: bảo vệ ACL của file/thư mục, giữ ngoài Git, không in hoặc
đưa vào log. Không dùng ổ mạng; filesystem phải hỗ trợ khóa và fsync. Một file chỉ có một writer.

Giao dịch SQLite dùng journal DELETE, `synchronous=FULL` và khóa EXCLUSIVE tới khi tiến trình
đóng; crash giải phóng khóa. Cursor theo tiền tố ACK liên tiếp, gộp ghi tối đa một lần/giây và
ép ghi tiền tố an toàn khi shutdown. Crash sau ACK trước commit có thể gửi lại. ID rỗng xóa
`Last-Event-ID`; frame chỉ có ID cũng xếp sau ACK đang chờ. Không trim hay diễn giải ID. Header
resume không gửi được là lỗi fatal, không retry vô hạn hay tự bỏ cursor.

Heartbeat mỗi 30 giây tách khỏi timestamp ACK, kể cả lúc SSE im lặng/backoff. Bảng
`observations` chỉ thêm dấu mốc `start`, `restart`, `connecting`, `connected`, `disconnected`,
`source_rejected`, `stopped`/`stopped_unconfirmed`, kèm heartbeat trước đó. Khoảng giữa các
dấu mốc là quan sát chưa xác minh, không xác định chính xác gap hoặc chứng minh nguồn đã tôn
trọng resume. Chưa có API hay ô dashboard đọc checkpoint này.

State hỏng/rỗng có sẵn, sai version/identity/journal hoặc writer trùng: exit 2 trước khi nối
Kafka, không reset file. Lỗi ghi/heartbeat khi đang chạy: exit 1. Kafka không khởi tạo được:
exit 3. HTTP 4xx trừ 408/429 hoặc header/URL không hợp lệ: exit 2 và giữ cursor. HTTP 200
không chứng minh resume thành công; các lỗi transport/408/429/5xx retry như trước. Khi lỗi,
giữ state để điều tra, không xóa/đổi file để tự đọc stream mới.

Chỉ kiểm tra state sau khi collector dùng file đó đã dừng (khóa EXCLUSIVE chặn reader khác).
Ví dụ truy vấn metadata không tiết lộ cursor:

```powershell
.\.venv\Scripts\python.exe -c "import sqlite3; db=sqlite3.connect('file:artifacts/collector-state/demo.sqlite?mode=ro', uri=True, timeout=0); print(db.execute('SELECT acked_at, heartbeat_at FROM state').fetchone()); print(db.execute('SELECT kind, observed_at, previous_heartbeat_at FROM observations ORDER BY id').fetchall()); db.close()"
```

Acceptance crash/restart và giới hạn: [plan checkpoint](../../docs/plans/thanh-checkpoint-collector.md).

Recording dự phòng là tùy chọn khi chạy collector local từ repo root:

```powershell
$env:PIPELINE_MODE = 'LIVE'
.\.venv\Scripts\python.exe -m ingestion.collector.app.main --record artifacts/recordings/demo.jsonl
```

Đường dẫn phải nằm trong `artifacts/recordings/`, không được tồn tại trước và không qua
symlink/junction. Chỉ event đã ACK liên tiếp được ghi; JSON lỗi hoặc không phải object bị bỏ khỏi
recording. User được thay bằng định danh giả ổn định trong một lần chạy; comment nguồn bị loại,
thay bằng `Reverted` khi khớp heuristic. Các trường cấu trúc khác (bao gồm metadata và title) giữ
giá trị nguồn; title theo yêu cầu được giữ nguyên và có thể chứa username/IP. File chỉ dùng local,
không commit trước khi Thành xử lý và kiểm tra quyền riêng tư. Recording không phải bản sao hoàn
chỉnh hay ẩn danh hoàn toàn; lỗi ghi làm collector dừng với mã lỗi. Muốn giữ file khi chạy trong
container phải bind-mount thư mục `artifacts/recordings` của host vào `/workspace/artifacts/recordings`.

Test integration dùng Kafka riêng, broker có thể truy cập từ host (test tạo/xóa một topic UUID của chính nó, SSE giả cục bộ):

```powershell
$env:WIKIPULSE_TEST_KAFKA = '127.0.0.1:49092'
.\.venv\Scripts\python.exe -m pytest ingestion/collector/tests/test_kafka_integration.py -q
```

Không dùng broker hoặc dữ liệu production cho integration test. Evidence và trạng thái nghiệm thu ở [plan W2](../../docs/plans/W2-THANH-01.md).

Broker phải quảng bá endpoint truy cập được từ host; với ví dụ trên, dùng IPv4
`127.0.0.1:49092` cả bootstrap lẫn advertised listener. Bài checkpoint tạo hai tiến trình CLI,
hard-kill đúng tiến trình của nó, đọc SQLite sau crash rồi kiểm tra header resume và heartbeat
30 giây bằng SSE giả; mất khoảng 45 giây. Test tự dọn topic UUID, không chứng minh retention
hoặc resume của Wikimedia thật. Cần venv có PySpark/Java cho `test_recording_spark.py`; nếu
host chưa có, bỏ riêng file đó và ghi rõ giới hạn khi báo kết quả.

## EC2 nghiệm thu tạm bằng Terraform

Luồng tự cài, lệnh chạy và cleanup nằm trong [README Terraform](terraform/README.md).

## Thử nghiệm thu revision lịch sử

Các công cụ dưới đây chỉ tạo dữ liệu trung gian để kiểm tra, chưa nối vào API/dashboard và
không chứng minh coverage đầy đủ. Nguồn snapshot `2026-10` hiện dùng định dạng TSV nén bzip2,
không header, 78 cột; tool từ chối schema khác. Nó loại revision có phần bị ẩn hoặc trang đã
xóa, chỉ lưu wiki, revision ID, thời gian và page ID; output là SQLite mới, không ghi đè file
đã có. Lỗi input rollback các revision và có thể để lại file SQLite rỗng; kiểm tra file đó
trước khi chủ động dọn và chạy lại. Timestamp bắt đầu bao gồm, kết thúc không bao gồm, UTC.
Nếu bỏ `--start`, tool lùi số tháng lịch từ `--end`: lấy `HISTORY_LOOKBACK_MONTHS`
từ biến môi trường, sau đó từ `.env` ở thư mục chạy (`--env-file` đổi đường dẫn), mặc định
`12`. Ví dụ thêm `HISTORY_LOOKBACK_MONTHS=3` vào `.env` để thử ba tháng. `--start` tường minh
ưu tiên hơn cấu hình này. Đây chỉ là thời hạn lọc snapshot, không tự chọn hoặc tải đủ file.

```powershell
.\.venv\Scripts\python.exe -m ingestion.collector.app.history_snapshot `
  --source E:\data\wikipulse\mediawiki-history\2026-10\viwiki\2026-10.viwiki.2026.tsv.bz2 `
  --output E:\data\wikipulse\history-staging\viwiki-example.sqlite `
  --wiki viwiki --snapshot 2026-10 `
  --start 2026-10-26T09:28:16Z --end 2026-11-26T09:28:16Z
```

Dump hoàn chỉnh được lưu dưới `E:\data\wikipulse\mediawiki-history\<snapshot>\<wiki>\`;
manifest cùng thư mục là nguồn tra cứu đường dẫn và kích thước. File tải dở `.part` nằm
cạnh dump tương ứng và không phải input hoàn chỉnh.

`history_bridge` đọc RecentChanges theo thời gian tăng dần, lưu tối thiểu wiki, revision ID,
event time/type và checkpoint cùng transaction trong SQLite, không lưu user, comment hoặc
title. Mỗi wiki/khoảng thời gian phải dùng file riêng; chạy lại với cùng tham số tiếp tục từ
checkpoint. Thiếu revision ID được đếm riêng, không suy ra tính đầy đủ. Tool yêu cầu start
chưa quá 29 ngày; sau 5 lỗi liên tiếp dừng
và giữ checkpoint. RecentChanges có giới hạn lưu trữ và không tương đương snapshot ở mọi loại
event, do đó trạng thái hoàn tất pagination không có nghĩa toàn bộ lịch sử đã được xác minh.
SQLite dùng WAL; file `.lock` bên cạnh database là khóa hệ điều hành, ngăn hai writer cùng mở
một database. Nếu báo database đang được dùng, kiểm tra tiến trình thu đang chạy trước khi
thử lại; không xóa file `.lock` để vượt khóa đang hoạt động.

```powershell
.\.venv\Scripts\python.exe -m ingestion.collector.app.history_bridge `
  --wiki viwiki --start 2026-11-01T00:00:00Z --end 2026-11-26T09:33:16Z `
  --db E:\data\wikipulse\recentchanges-bridge\viwiki-20261101-20261126.sqlite
```

Nếu thu cả hai wiki, dùng `history_bridge_queue` với `--en-db`, `--vi-db`, `--start` và
`--end`: một tiến trình gửi request tuần tự, cách nhau 6 giây; không chạy các tiến trình
`history_bridge` song song. Lệnh trên chỉ là ví dụ cho một wiki:

```powershell
.\.venv\Scripts\python.exe -m ingestion.collector.app.history_bridge_queue `
  --start 2026-11-01T00:00:00Z --end 2026-11-26T09:33:16Z `
  --en-db E:\data\wikipulse\recentchanges-bridge\enwiki-20261101-20261126.sqlite `
  --vi-db E:\data\wikipulse\recentchanges-bridge\viwiki-20261101-20261126.sqlite
```

`history_reconcile` so sánh hai SQLite theo wiki/revision ID và khoảng UTC, chỉ in số tổng;
kết quả luôn `unverified` cho đến khi có quy trình xác minh coverage. Có thể dùng
`python -m ingestion.collector.app.history_reconcile --help` xem các tham số. Với nguồn LIVE,
chọn `--left-kind live`: dùng timestamp revision gốc khi có để chọn cửa sổ; `timestamp_mismatch`
so sánh `meta.dt` với RecentChanges, còn các bộ đếm `matched_source_revision_time_*` chỉ áp dụng
cho các khóa khớp. `live_source_revision_time_missing` đếm toàn bộ LIVE trong cửa sổ thiếu thời
gian revision gốc; `source_revision_time_mismatch_any_in_window` bao gồm sai lệch qua biên
chỉ với các khóa còn trong cả hai input (`mismatch_scope=retained_keys_only`). Nên lập chỉ mục
và thu bridge với khoảng rộng hơn khoảng đối soát. `declared_interval_padding_seconds` chỉ là
độ đệm tính từ các khoảng khai báo, không chứng minh dữ liệu thực sự đầy đủ trong phần đệm.

`history_live_index` là công cụ thử nghiệm tùy chọn, cần cài
`pip install -r ingestion/collector/requirements-history.txt`. Nó đọc một danh sách file
Bronze Parquet tại thời điểm bắt đầu, tạo SQLite chỉ chứa khóa revision và thống kê; không
lưu payload, user hay comment. File Bronze đang chạy có thể chưa phản ánh chính xác các
commit của Spark; nó dùng timestamp revision gốc để lọc nếu có, ngược lại dùng `meta.dt`.
Mẫu này luôn có coverage `unverified`, không dùng làm bằng chứng
đầy đủ; dùng `python -m ingestion.collector.app.history_live_index --help` xem tham số.

`history_export` dùng cùng thư viện PyArrow để xuất một SQLite staging ra Parquet cho Spark;
phải chọn `--source-kind snapshot`, `bridge` hoặc `live`. File xuất chứa wiki, revision ID,
event time, page ID nếu có, nguồn, snapshot, trạng thái pagination, time basis và export ID
thành các cột Spark đọc được; `coverage=unverified`. Snapshot/LIVE có thêm SHA-256 tự tính của
SQLite nguồn; giữ SQLite LIVE để tra danh sách và fingerprint file Bronze dùng tạo chỉ mục.
Các file từ
những nguồn này có thể trùng nhau: không cộng số dòng giữa các nguồn trước khi hợp nhất theo
contract. Mỗi output là một thư mục được công bố nguyên tử, bên trong có `data.parquet` và
`_manifest.json`; manifest chứa khoảng nguồn, số dòng, trạng thái và SHA-256 tự tính của
Parquet, kể cả khi không có dòng. Spark bỏ qua file bắt đầu bằng `_` khi đọc thư mục.
Spark cũng bỏ qua manifest nếu đưa trực tiếp vào `spark.read.json`; consumer phải đọc tường minh
bằng filesystem phù hợp, xác thực manifest, hash và số dòng trước khi sử dụng. Probe local trong
`artifacts/history-spark-probe-v4.py` minh họa cách làm, chưa phải consumer production. Ví dụ:

```powershell
.\.venv\Scripts\python.exe -m ingestion.collector.app.history_export `
  --source E:\data\wikipulse\history-staging\viwiki-1month-snapshot-202610-v2.sqlite `
  --output E:\data\wikipulse\history-parquet\pilot-1month\viwiki-example.parquet `
  --source-kind snapshot
```

`python -m ingestion.collector.app.history_verify_bundle <đường-dẫn-output>` kiểm tra tên file,
SHA-256 tự tính, footer/manifest, số dòng và provenance từng dòng; công cụ trả
`integrity=validated` nhưng vẫn `coverage=unverified`. Nó không chứng minh tính đầy đủ của nguồn
hay xác thực checksum do Wikimedia cung cấp.

`history_gap` đọc log counters JSON qua stdin và in các khoảng ứng viên quanh reconnect hoặc
reset counter, mặc định thêm 120 giây hai phía. Ví dụ trong PowerShell:

```powershell
docker logs wikipulse-history-live-collector-1 2>&1 |
  .\.venv\Scripts\python.exe -m ingestion.collector.app.history_gap --padding-seconds 120
```

Các khoảng này chỉ được suy ra từ mẫu counters, luôn `unverified`; không chứng minh sự kiện
đã mất hoặc không có gap ngoài các khoảng được ghi nhận. Công cụ chưa tự gọi API bù, chưa
phát hiện mọi lần thiếu log hay khi tiến trình ngừng mà không có mẫu tiếp theo.

### Registry và worker recovery nội bộ

`history_recovery` là CLI opt-in, không tự khởi chạy cùng collector. Registry hiện dùng
schema v2, WAL, `synchronous=FULL` và khóa OS một writer, chỉ đặt trên filesystem local
hỗ trợ khóa/fsync. Writer nâng registry v1 hợp lệ lên v2 trong transaction, giữ các job
và bổ sung định danh registry để đối chiếu bundle recovery.
Giữ registry cùng thư mục staging đi kèm; không copy riêng file SQLite khi writer đang chạy.
Không tái sử dụng database khác làm registry. Công cụ không đổi Kafka/Silver/API hoặc replay vào LIVE.

```powershell
$registry = 'E:\data\wikipulse\recovery-registry\coverage.sqlite'
python -m ingestion.collector.app.history_recovery --db $registry add `
  --wiki viwiki --start 2026-11-26T22:00:00Z --end 2026-11-26T23:00:00Z --kind candidate
python -m ingestion.collector.app.history_recovery --db $registry status
python -m ingestion.collector.app.history_recovery --db $registry run --steps 1 `
  --api-lock-dir E:\data\wikipulse\recentchanges-bridge
```

`--db` bắt buộc cho mọi lệnh; thời gian phải có timezone, chuẩn hóa UTC microsecond,
khoảng `[start,end)` không được nằm trong tương lai. Exact duplicate `(wiki,start,end,kind)`
dùng lại job; các khoảng overlap giữ riêng, không cộng chúng thành tỷ lệ coverage.

| Lệnh | Ý nghĩa |
| --- | --- |
| `add --wiki enwiki\|viwiki --start ISO --end ISO [--kind candidate\|heartbeat\|checkpoint\|offset\|resume_rejected] [--known-gap]` | Mặc định candidate/unverified; chỉ bật known-gap khi operator có evidence thiếu thực sự |
| `checkpoint --wiki ... --file PATH` | Đọc read-only checkpoint v1 đã dừng hoặc bản copy nhất quán; nhập restart/reconnect/rejection và heartbeat trễ hơn 60 giây; không đọc cursor/ACK |
| `fallback JOB_ID` | Sau khi xử lý/đánh giá resume runtime, chủ động chuyển job đang chờ Kafka/SSE sang bù revision riêng |
| `snapshot JOB_ID --file PATH --snapshot YYYY-MM` | Gắn dump local đúng tên partition, bao trọn khoảng job đang chờ snapshot; không tải file mới |
| `run [--steps N] --api-lock-dir PATH` | Mặc định 1, tối đa 1.000 bước; mỗi bước tối đa một trang RecentChanges hoặc một partition snapshot |
| `retry JOB_ID` | Chạy lại job failed sau khi xử lý nguyên nhân; giữ ID, scope, coverage và checkpoint trang, reset bộ đếm lỗi |
| `status` | JSON metadata/tổng số revision, không in đường dẫn nguồn hoặc cursor/payload |

`checkpoint`/`offset` vào `waiting` với hành động bàn giao collector/Spark resume hiện có;
offset cần operator cung cấp khoảng UTC, không suy thời gian từ số offset. Không tự restart
hay sửa checkpoint của các runtime đó. `fallback`, candidate, heartbeat và resume_rejected
dùng Bridge RecentChanges nếu start còn trong ngưỡng an toàn 29 ngày; quá ngưỡng chuyển
`waiting/snapshot_required`. Snapshot chỉ có bounds nominal, không chứng minh nguồn đầy đủ.

**Khóa API:** tất cả worker/bridge/queue gọi Wikimedia phải dùng cùng `--api-lock-dir`
(thư mục chứa bridge DB của queue đang có). Khóa bận thì retry sau 30 giây, không tiêu budget
lỗi nguồn. Giữ khóa trong request và chờ 6 giây sau trang thành công. Không chạy worker với
một thư mục khóa khác để né queue đang chạy.
Worker lưu cooldown nguồn vào `.wikipulse-wikimedia-api.lock` dưới cùng khóa, flush/fsync
trước khi nhả; job/registry khác và lượt bridge/queue khởi động mới tôn trọng thời gian này.
Không xóa/reset lockfile để bỏ qua Retry-After. Bridge/queue đang giữ khóa dùng vòng retry
hiện có; không phải daemon điều phối chung mới.

Job `queued → running → queued/completed` theo pagination; lỗi nguồn `retry` với backoff
30–300 giây và không sớm hơn Retry-After, tối đa 5 lỗi liên tiếp rồi `failed`. Lịch retry lưu
bền; restart trả running về queued và đọc lại checkpoint Bridge. Snapshot công bố staging
nguyên tử; retry không dùng output dở. CLI không tự chờ lịch retry hoặc chạy nền: gọi lại run
khi tới hạn. Exit 0 là lệnh đã xử lý (xem status của job), 1 là lỗi state/input/I/O đã che chi
tiết, 2 là sai cú pháp CLI. Không tự xóa file staging khi lỗi.
Bridge đã commit trang cuối được nhận lại sau crash kể cả khi nguồn vừa quá ngưỡng retention;
không gọi lại API để đọc một kết quả đã hoàn tất. Dump bz2 cắt cụt cũng chịu giới hạn retry,
không làm dừng các job còn lại trong run hữu hạn.

`completed` chỉ là hoàn tất đọc nguồn trong scope đã khai báo; `rows=0`, ACK, resume,
heartbeat, pagination hay counts khớp đều không nâng coverage. `coverage` giữ `unverified`
hoặc `gap` đã biết; retry không hạ gap. Registry không có lệnh đánh verified. API/dashboard
có reader tùy chọn để xem trạng thái job riêng với counts/coverage; reader hiện chỉ nhận
schema v1 và chưa tương thích với registry v2 do writer hiện tại tạo hoặc nâng cấp.
Việc sửa consumer chờ Nhân tại [BL-THANH-56](../../docs/backlog.md#nhân). Snapshot ID,
route/phương pháp, loại quan sát, khoảng UTC và checked_at được giữ để đối soát sau.

### Xuất bundle recovery và kiểm tra trước publication

Chỉ xuất bundle recovery sau khi registry báo job `completed`. Lệnh đọc registry và staging
ở chế độ chỉ đọc; không truyền đường dẫn staging bằng tay và không sửa trạng thái job:

```powershell
$registry = 'E:\data\wikipulse\recovery-registry\coverage.sqlite'
$job = 42
$bundle = 'E:\data\wikipulse\history-parquet\recovery-job-42'
python -m ingestion.collector.app.history_export `
  --recovery-db $registry --job-id $job --output $bundle
python -m ingestion.collector.app.history_verify_bundle $bundle
```

Bridge chỉ được xuất khi đã hết pagination (`complete=1`, `cursor=null`); snapshot phải có
checksum source, khoảng yêu cầu hợp lệ và bounds hiệu dụng đúng partition. Bundle recovery
dùng `manifest_version=2`, giữ `coverage=unverified`, liên kết registry/job/route/rows/missing
và ghi checksum staging bridge. Nếu staging đổi sau export, kể cả còn file WAL chưa
checkpoint, merge cuối sẽ từ chối bundle. Merge kiểm tra lại registry/staging sau bước
verify, ngay trước công bố; retry và trường hợp publication đã được tiến trình khác tạo
cũng kiểm tra lại trước khi trả kết quả. Giữ nguồn recovery cố định trong lúc merge;
các lần kiểm tra này không khóa writer hoặc thay đổi trạng thái job.

### Hợp nhất revision và batch có phiên bản

`history_merge` chỉ chạy batch ingestion local, theo [contract hợp nhất](../../docs/contracts.md#hợp-nhất-revision-lịch-sử-plan-con-4).
Cài dependency tùy chọn trong `requirements-history.txt`. Không cần Spark, không gọi API
Wikimedia, không đổi collector/Kafka, watermark, checkpoint, Bronze hay serving LIVE.
API/dashboard lịch sử là plan con 5, chưa tự đọc output này.

Input là thư mục bundle do `history_export` tạo, có `data.parquet` và `_manifest.json`.
Đóng băng danh sách bundle trước khi chạy; không dùng thư mục SQLite/Parquet đang bị writer
thay đổi. Batch kiểm checksum/schema/provenance trên bản copy riêng, rồi kiểm lại nguồn
trước publication. LIVE bundle phải có `counts.conflicting` hợp lệ bằng 0; thiếu hoặc
nonzero làm batch lỗi, không âm thầm bỏ nguồn. Lặp lại cùng bundle không tăng số revision.

```powershell
$out = 'E:\data\wikipulse\revision-batches\example'
$batch = python -m ingestion.collector.app.history_merge build `
  --bundle E:\data\wikipulse\history-parquet\recovery-job-41 `
  --bundle E:\data\wikipulse\history-parquet\recovery-job-42 `
  --output-root $out --wiki viwiki `
  --start 2026-10-26T09:28:16Z --end 2026-11-26T09:28:16Z `
  --t0 2026-11-26T09:28:16Z --recovery-db $registry | ConvertFrom-Json
if ($LASTEXITCODE -ne 0) { throw 'History batch failed' }
python -m ingestion.collector.app.history_merge verify (Join-Path $out $batch.version_id)
```

`build` yêu cầu ít nhất một `--bundle`, `--output-root`, `--wiki enwiki|viwiki`,
`--start`, `--end`, `--t0`. Timestamp có timezone, chuẩn hóa UTC microsecond; scope là
`[start,end)`. T0 là mốc đã đóng băng của run, không tự đổi sang thời gian retry. Tất cả
bundle phải cùng wiki. `--corrections PATH` và `--coverage PATH` tùy chọn, mỗi file là
một JSON array; mặc định rỗng. Không đổi biến môi trường hoặc `.env.example`.

| Input tùy chọn | Trường bắt buộc cho từng phần tử, không nhận trường khác |
| --- | --- |
| corrections | `wiki`, `revision_id` (int dương), `status` (`hidden`, `deleted`, `inaccessible`, `public`), `checked_at` (UTC ISO có timezone), `source` (`api`, `snapshot`, `review`), `evidence_sha256` (64 ký tự hex thường), `reviewed` (phải là `true`) |
| coverage | `wiki`, `start_utc`, `end_utc`, `status` (`gap`, `unverified`), `source` (`registry`, `reconciliation`, `review`), `snapshot` (`YYYY-MM` hoặc null), `method` (`checkpoint_observation`, `source_comparison`, `manual_review`), `checked_at`, `evidence_sha256` (64 ký tự hex thường) |

Evidence được operator chuẩn bị từ nguồn đã review; CLI không xác minh thẩm quyền reviewer
hay nội dung tài liệu chỉ từ hash/`reviewed`. Không điền user/IP/title/comment, raw response,
cursor hay đường dẫn nhạy cảm vào evidence. Không tự chuyển `badrevids` thành deleted.
Correction thời gian mới nhất áp dụng; cùng khóa/cùng checked_at nhưng khác trạng thái
bị từ chối. Chỉ public evidence mới hơn đã review mới phục hồi revision bị loại; conflict
timestamp/page vẫn phải xử lý nguồn rồi tính lại, public không xóa conflict.

Output dưới `$out/<version_id>/` có đúng bốn file:

- `observations.parquet`: các observation tối thiểu `wiki`, `revision_id`, `event_time`,
  `page_id`, `time_basis`, `source_id`; null vẫn được giữ. `source_id` trỏ tới manifest
  nguồn đầy đủ trong request của `_manifest.json`, gồm export/snapshot/provenance.
- `revisions.parquet`: một khóa/wiki, status, revision time/page nhất quán hoặc null,
  observation_count. Status là `eligible`, `timestamp_conflict`, `page_conflict`,
  `unresolved_time`, `hidden`, `deleted`, `inaccessible` hoặc `outside_interval`.
  Khi nhiều lý do cùng có, visibility loại trước, rồi timestamp/page/time/interval;
  observation vẫn giữ evidence cho các lý do còn lại.
- `counts.parquet`: `wiki`, `period` (day/week/month), bucket_start/end, interval_start/end,
  `partial`, `revision_count`, `coverage`. Tuần bắt đầu thứ Hai 00:00 UTC; bucket biên
  được clip theo scope và đánh partial. Kể cả bucket 0 vẫn có coverage unverified/gap.
- `_manifest.json`: request đóng băng và policy_version, phiên bản SHA-256 xác định,
  summary, checksum và số dòng của ba Parquet; không có đường dẫn nguồn local.
  Schema cố định trong module và được verifier đối chiếu, không nhúng vào manifest.

Mọi observation trong các bundle được giữ để bắt cả conflict có timestamp ngoài scope;
`keys`, `observations`, `status_counts` trong summary là toàn bộ tập input. Chỉ eligible
và nằm trong scope mới tăng `revision_count`; fallback meta.dt đơn lẻ không được gán kỳ.
Không cộng các period với nhau, không suy chỉ số editor/risk/trend từ revision count.
Input/coverage/corrections/policy mới tạo phiên bản mới và tính lại toàn khoảng, không cộng
vào bản trước. Cùng input đóng băng và tham số UTC tương đương dùng lại bản đã verify;
output đã có nhưng sai identity/checksum bị từ chối, không ghi đè để sửa.

Publication rename nguyên tử không ghi đè trên filesystem local (Windows hoặc Linux
có renameat2). Ghi staging cùng filesystem, đóng/flush file rồi verify trước rename;
không có latest pointer. Crash trước rename có thể để thư mục `.revision-batch-*`,
không phải output hợp lệ; không tự xóa staging của run khác. Crash sau rename nhưng mất
response có thể retry cùng request. `verify` kiểm identity, file inventory, checksum,
schema/counts và đối chiếu buckets với eligible revisions; integrity không phải coverage.
Exit 0 là build/verify thành công, 1 là lỗi input/I/O/publication đã che chi tiết, 2 là
sai cú pháp CLI. Không dùng tool này để xác nhận coverage verified hoặc trạng thái công
khai hiện tại. Việc chọn phiên bản phục vụ/correction phiên bản cũ phải được bàn giao
trong plan API/dashboard; các phiên bản trước không bị sửa hoặc tự xóa.

Xem trạng thái và giới hạn thực tế tại [plan lịch sử](../../docs/plans/final-checker-lich-su-revision.md).

### Chỉ mục trang lịch sử

Tạo chỉ mục SQLite ngoài publication để API xếp hạng revision theo trang:

```powershell
.venv\Scripts\python -m ingestion.collector.app.history_page_index <publication-dir> <index.sqlite> --wiki <wiki> --version <version-sha256>
```

Builder verify publication, đếm từng ngày UTC từ revision eligible và ghi output mới
nguyên tử; page ID null/không dương được đếm riêng. Không ghi vào publication hoặc
thay thế coverage. Output phải cùng filesystem với staging và chưa tồn tại.
