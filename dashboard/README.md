# Dashboard Streamlit — Mạnh

Module giao diện trực quan hóa của nền tảng WikiPulse, xây dựng trên Streamlit.

## Tổng quan và cấu trúc

Dashboard cung cấp 5 trang đọc dữ liệu từ FastAPI (LIVE qua Cassandra; lịch sử qua continuity hoặc publication tùy trang):
- **Overview**: Chọn khoảng 5, 15, 30 hoặc 60 phút theo wiki; xem KPI, so sánh kỳ trước và bốn biểu đồ activity, cơ cấu sự kiện, đặc điểm chỉnh sửa, xu hướng bot/ẩn danh. Dữ liệu lấy qua `GET /api/v1/activity` và `GET /api/v1/activity/range`. Phút thiếu là khoảng trống, không phải 0; đủ số dòng không chứng minh nguồn đầy đủ.
- **Trending**: Chọn wiki, namespace, Top-N và cửa sổ 5/15/30/60 phút; biểu đồ xếp hạng, mức tham gia, thống kê chỉnh sửa theo phút cho tối đa 5 trang và panel chi tiết (`GET /api/v2/trends`, `GET /api/v2/trends/page-activity`). Biên tập viên là số ước tính; dữ liệu phục vụ tạm tính, phút thiếu là chưa biết thay vì 0. API cũ 5 phút vẫn giữ nguyên.
- **Trending ngày/tháng**: Xếp hạng revision quan sát trong canonical continuity, chỉ tính revision có `page_id`. Chỉ số “Revision có thông tin trang” cho biết số đã gắn trang trên tổng revision quan sát; revision chưa có ID không góp vào xếp hạng. Khoảng sau T_x chỉ là dữ liệu quan sát, chưa khẳng định đầy đủ. Mặc định chọn ba tháng cho chế độ tháng; khoảng dài có thể chậm.
- **Suspicious Edits**: Lọc theo phút, điểm, tín hiệu và bot trước giới hạn của API; các KPI, biểu đồ điểm/tín hiệu và tìm trang chỉ áp dụng trên danh sách đã tải. Chọn hàng để xem chi tiết và liên kết so sánh revision nếu có. Điểm là số nguyên trong thang 0–100, các giá trị hiển thị lấy từ dữ liệu, không cố định theo trọng số hiện hành.
- **System Status**: Kiểm tra readiness API/Cassandra từ `GET /health`; Kafka chưa được kiểm tra. Lịch sử trạng thái và thời gian phản hồi chỉ lưu tối đa một giờ trong phiên dashboard, không giám sát liên tục khi người dùng rời phiên.
- **Revision History**: Hiển thị T_x, độ trễ, số revision canonical và segments continuity LIVE theo wiki; chọn khoảng UTC và kỳ ngày/tuần/tháng. Publication đóng băng, coverage và provenance theo version vẫn ở phần riêng; nguồn fixture luôn ghi rõ **REPLAY · replay_fixture**.

Sidebar nhóm các trang thành Workspace và Data & Infrastructure. Overview lịch sử
đếm các kỳ có nhãn Full/Data/Gap; một kỳ có thể chưa trọn hoặc có nhiều trạng thái,
hãy xem các interval trong Revision History để biết ranh giới. Timeline continuity
dùng các khoảng từ cùng response; ảnh chụp luôn có nhãn riêng và không phải LIVE.
System Status không phụ thuộc wiki; Kafka chưa có health check.

### Cấu trúc mã nguồn

```text
dashboard/
├── app.py                   # Entrypoint: cấu hình sidebar, router, auto-refresh 60s
├── api_client.py            # Client HTTP kết nối FastAPI qua httpx, chuẩn hóa state và lỗi v0.2
├── history_contract.py      # Whitelist/schema lịch sử, biên UTC, kiểm scope/version/kỳ
├── views/
│   ├── overview.py          # Render trang Overview (metrics + bar chart UTC)
│   ├── trending.py          # Render trang Trending (Top-N + link Wikipedia)
│   ├── suspicious_edits.py  # Render trang Suspicious Edits (filters + event detail)
│   ├── system_status.py     # Render trang System Status (readiness API/Cassandra)
│   ├── revision_history.py  # Publication revision, coverage và recovery registry riêng
│   └── future.py            # Helper dự phòng cho endpoint chưa triển khai (501)
├── tests/
│   ├── test_api_client.py   # Test client, contract v0.2, privacy guard, handling lỗi 404/422/503
│   ├── test_app.py          # Streamlit AppTest hồi quy 4 trang cũ
│   └── test_revision_history.py # Mock HTTP + AppTest lịch sử/UTC/schema/lỗi/version
├── Dockerfile               # Container image cho Streamlit service
└── requirements.txt         # streamlit, httpx, altair
```

## Cách chạy

### 1. Chạy trong Docker Compose (khuyến nghị cho demo)

Dashboard khởi động cùng stack chính qua Docker Compose:

```bash
docker compose up -d dashboard
```

Mở trình duyệt tại: `http://localhost:8501`.

### 2. Chạy local từ máy host

Yêu cầu đã kích hoạt virtualenv `.venv` và cài đặt dependencies:

```bash
# Từ thư mục gốc của repository:
streamlit run dashboard/app.py
```

Khi chạy local, cấu hình URL trỏ tới cổng host của API:
```powershell
# PowerShell:
$env:DASHBOARD_API_URL="http://localhost:18000"
streamlit run dashboard/app.py
```

## Biến môi trường

| Biến | Mặc định | Mô tả |
|---|---|---|
| `DASHBOARD_API_URL` | `http://localhost:18000` (local) / `http://api:8000` (container) | Base URL của dịch vụ FastAPI |
| `WIKI_ALLOWLIST` | `enwiki,viwiki` | Danh sách wiki hiển thị ở menu chọn |
| `DASHBOARD_HOST_PORT` | `8501` | Cổng map ra máy host |

## Cơ chế làm mới dữ liệu

- Overview, Trending và Suspicious Edits mặc định tự làm mới mỗi 60 giây, có thể tắt; Suspicious Edits tạm dừng khi chọn sự kiện và cho phép tiếp tục.
- System Status mặc định tự kiểm tra mỗi 30 giây, có thể tắt hoặc chọn 10/30/60 giây; nút kiểm tra ngay thực hiện yêu cầu mới.
- Các thay đổi Wikipedia hoặc tự cập nhật trong sidebar chỉ có hiệu lực khi nhấn **Apply changes**; nút bị vô hiệu nếu chưa có thay đổi. System Status có nút kiểm tra ngay riêng.
- Revision History dùng nhịp làm mới của trang (60 giây khi bật tự làm mới) hoặc tương tác. Mỗi lượt tự tính lại khoảng hiển thị theo T_x và mốc thời gian của API.

## LIVE continuity của revision

### Snapshot publication cho dashboard

Đặt `DASHBOARD_HISTORY_SOURCE=publication` để Overview và Trending ngày/tháng
dùng API publication v1 và chỉ số revision quan sát từ snapshot cố định; Revision
History hiển thị publication và không yêu cầu continuity LIVE. Giá trị mặc định
là continuity hiện tại; không tự chuyển nguồn khi API lỗi. API cần cấu hình cả
publication và page index theo wiki. Các revision thiếu page ID không thuộc bảng
xếp hạng. Snapshot không tự tiến theo LIVE và không công bố T_x hoặc Full/Data/Gap.

Khi triển khai từng wiki trên EKS, giữ `DASHBOARD_HISTORY_SOURCE=publication` và đặt
`DASHBOARD_HISTORY_CONTINUITY_WIKIS=viwiki` để chuyển riêng viwiki sang continuity
ở Overview, Trending và tab Continuity của Revision History. Tab Publication vẫn
đọc bản đã công bố của wiki đó.

Khi bật enwiki trên Ohio, dùng `DASHBOARD_HISTORY_CONTINUITY_WIKIS=viwiki,enwiki`
và đặt `DASHBOARD_ENWIKI_CONTINUITY_API_URL` thành địa chỉ Service nội bộ của
continuity enwiki. Chỉ ba truy vấn policy 2 của enwiki đi qua Service này. Dữ
liệu phút, publication và các truy vấn viwiki tiếp tục dùng `DASHBOARD_API_URL`.

### Chế độ thử nghiệm ảnh chụp (opt-in)

Nếu operator cấu hình `DASHBOARD_FROZEN_WINDOWS`, Revision History dùng riêng API
`/api/v2/history/frozen-continuous-revisions`; không gọi hoặc fallback sang continuity
LIVE v1, kể cả khi cấu hình hỏng hoặc wiki không có trong map. Ví dụ định dạng:

```powershell
$env:DASHBOARD_FROZEN_WINDOWS = '{"enwiki":{"scope_start":"2026-01-01T00:00:00Z","cutoff":"2026-11-01T00:00:00Z"}}'
```

Các biên phải lấy từ selection/receipt tin cậy phù hợp với API; client đối chiếu scope,
cutoff, wiki, capture bounds, counts và status, từ chối query vượt cutoff. Cutoff là
biên event-time, không phải thời điểm chụp chính xác; UI hiển thị khoảng capture và
T_x của ảnh chụp, không coi đây là trạng thái realtime. Request frozen dùng timeout
120 giây riêng; timeout các endpoint LIVE giữ nguyên. Bỏ biến để dùng v1 như trước.
Trong chế độ ảnh chụp, tự động cập nhật mặc định tắt và có tùy chọn riêng với LIVE;
người dùng vẫn có thể bật lại bằng Apply changes. Điều này tránh liên tục kiểm hash
snapshot lớn khi chưa có thiết kế immutable-copy được nghiệm thu.
Đây là prototype, chưa deploy hoặc chuyển EKS; hash snapshot lớn và trust anchor API
vẫn cần review và benchmark trước khi bật. Overview/Trending lịch sử dùng canonical
continuity local, không tự ghép với continuity snapshot đóng băng. Trên biểu đồ Overview
và Revision History, legacy `unverified` hiển thị là `Không xác định`; đây chỉ là
nhãn UI, không thay enum API hoặc gán Full.

Revision History hiển thị **Continuity LIVE** trước phần publication lịch sử.
UI lấy phạm vi từ `GET /api/v2/history/continuous-pages-scope`; số đếm,
segments, mốc T_x và vạch trên hai biểu đồ lấy từ cùng phản hồi
`GET /api/v2/history/continuous-revisions`.

Trang mặc định tự cập nhật mỗi 60 giây, gồm mốc T_x và khoảng theo dõi LIVE.
Có thể tắt **Tự động cập nhật mỗi phút**; lựa chọn được giữ khi đổi trang.

- Cửa sổ tự động kết thúc tại `as_of` và mở rộng trước `T_x` thêm một phần tư độ trễ để phần Full chiếm khoảng 20% trục thời gian. Giữ tối thiểu 60 phút khi phạm vi dữ liệu cho phép. Biểu đồ revision tự nhóm theo 5 phút đến hết 1 ngày, 15 phút khi trên 1 đến 6 ngày, 1 giờ khi trên 6 đến 14 ngày và 1 ngày khi dài hơn. Bộ chọn ngày/tuần/tháng hiển thị khi bật **Chọn khoảng thời gian** hoặc mở tab **Publication**. API giới hạn 24 tháng lịch, 100.000 segments và 733 kỳ. Bảng hiển thị tối đa 2.000 segments.
- T_x và độ trễ lấy từ server. `as_of` là thời điểm server đọc state. Tổng revision chỉ tính các khóa quan sát trong khoảng được hiển thị.
- `full` là continuity theo policy của project trước T_x, không bảo đảm đủ tuyệt đối và không tương đương `verified`. Sau T_x, `data` là phút có revision quan sát, `gap` là phút chưa có quan sát, không chứng minh mất sự kiện. Segments chỉ bao phủ khoảng truy vấn. Coverage ngày/tuần/tháng có thể gom nhiều trạng thái; xem segments để biết biên T_x chính xác.
- Bucket `gap` có `revision_count=null`: bảng ghi **Chưa biết**. Trong khoảng tự động, nền màu hổ phách đánh dấu kỳ có Gap, cột chỉ hiện nếu có revision quan sát. Bucket Full rỗng vẫn có số đếm hợp lệ bằng 0.
- API 503, 404/thiếu state, timeout hoặc response sai contract hiển thị LIVE chưa biết và bỏ số liệu LIVE cũ; publication hợp lệ vẫn hiển thị riêng. API fail closed bằng 503 khi wiki có conflict chưa giải quyết. Coverage publication giữ nguyên enum `unverified`/`gap` và không được nâng thành full từ continuity/recovery.

Nguồn của dashboard vẫn là `DASHBOARD_API_URL`. Người vận hành trỏ dashboard LIVE
hiện có tới API cô lập khi API đó sẵn sàng, ví dụ `http://127.0.0.1:18089`;
port thực tế do runtime chọn. `HISTORY_CONTINUITY_DATABASES` là JSON map wiki → SQLite
đặt ở **process API**, không phải trình duyệt hay process dashboard. Xem
[API README](../api/README.md#revision-continuity-separate-opt-in-reader) cho cấu hình,
scope và lỗi. `/health` Cassandra không chứng minh continuity sẵn sàng.

## Lịch sử revision (plan con 5)

Phần publication chỉ GET `/api/v1/history/revisions`, `/api/v1/history/coverage` và `/api/v1/history/recovery-jobs`. Contract chi tiết và cấu hình chọn publication/registry nằm tại [contract plan con 5](../docs/contracts.md#phục-vụ-revision-lịch-sử-plan-con-5) và [API README](../api/README.md); `/health` Cassandra không chứng minh history sẵn sàng. Không có thao tác tạo/retry recovery job hay đổi publication từ UI.

- Khoảng mặc định lấy từ response publication của wiki được chọn, không lấy đồng hồ hiện tại. Nhập ISO có timezone ở hai ô start/end; UI chuẩn hóa UTC và giải thích `[start,end)` (end exclusive). Mỗi biên phải là 00:00 UTC hoặc đúng biên tương ứng của publication, kể cả biên trong ngày; toàn khoảng nằm trong publication và tối đa 24 tháng lịch. Tuần bắt đầu thứ Hai UTC, tháng theo lịch. Đổi wiki/version đặt lại khoảng mặc định.
- Tổng và biểu đồ chỉ dùng response đúng wiki/query/period/version. Bucket partial chỉ tính phần giao. Thiếu/trùng/sai schema/bucket lỗi làm response bị từ chối, không nối biểu đồ qua phần chưa biết và không tự điền 0. Số 0 hợp lệ chỉ là không thấy khóa revision đủ điều kiện trong nguồn đóng băng; lỗi/không có publication hiển thị **Chưa biết**.
- Provenance giữ source ID/kind/snapshot/bounds, T0, policy, correction count toàn publication và version; thiếu giữ null. Coverage chỉ `unverified`/`gap`, cùng scope/version/provenance với revisions mới được ghép. Không khẳng định nguồn đầy đủ hay revision còn công khai hiện tại. Timestamp `generated_at` chỉ là thời điểm phản hồi.
- Registry là nguồn tùy chọn: 503 là trạng thái job chưa biết, khác danh sách job rỗng. Registry lỗi hoặc coverage lỗi không che biểu đồ revisions hợp lệ. `completed` không đổi coverage publication; `checked_at` có thể cũ. Số dòng quan sát của job chưa hợp nhất, không phải revision_count. UI hiển thị tối đa 20 job và báo `has_more` nếu còn.
- Schema client từ chối field thừa ở mọi tầng, timestamp không phải UTC, số đếm âm/bool, enum sai và scope/version không khớp. Lỗi trả thông điệp an toàn, không đưa raw source exception/payload vào UI. Không dùng fixture làm fallback cho nguồn observed.

## Kiểm thử

Overview và Trending có lựa chọn Phút/Giờ/Ngày/Tháng. Giờ dùng cùng bộ biểu đồ với Phút và có các khoảng 2, 4, 8, 16, 24 giờ, mặc định 2 giờ. API trả số liệu từ Silver theo mốc UTC đã tổng hợp, bỏ trống giờ chưa có quan sát. Overview ở chế độ LIVE hiển thị thêm giờ đang tích lũy trên bốn biểu đồ, cộng các dòng Phút đã nhận kể từ đầu giờ UTC. Hai trục thời gian chỉ có vạch ở mốc tròn giờ. Khi sang giờ mới, giờ vừa qua lên biểu đồ sau khi có kết quả tổng hợp. KPI dùng các giờ đã tổng hợp và so sánh với kỳ UTC liền trước có cùng độ dài khi đủ dòng giờ ở cả hai kỳ và giá trị gốc khác 0. `DASHBOARD_HOURLY_API_URL` trỏ tới API Giờ nếu dashboard đi qua một proxy riêng. Ngày và Tháng của Trending xếp hạng theo số revision có page ID;
tên trang tra từ Wikipedia là tên hiện tại, không phải tên lịch sử. Nếu không tra được,
dashboard hiển thị page ID. Nguồn publication chỉ hiện các lựa chọn lịch sử Ngày/Tháng.

Bộ test sử dụng `streamlit.testing.v1.AppTest` để kiểm tra logic render UI, bộ lọc, xử lý lỗi và phản hồi API mock mà không cần chạy cụm dịch vụ thật:

```powershell
# Chạy toàn bộ test của dashboard:
.venv\Scripts\python -m pytest dashboard/tests -q

# Lịch sử riêng; basetemp ngắn tránh MAXPATH trên Windows, tắt pytest cache:
.venv\Scripts\python -m pytest dashboard/tests/test_revision_history.py dashboard/tests/test_revision_history_continuity.py dashboard/tests/test_api_client.py -q -p no:cacheprovider --basetemp "$env:TEMP\wp-history-tests"
```

## Giới hạn và tuân thủ

- **Privacy**: Tiêu đề trang và khóa dự phòng có thể chứa tên người dùng hoặc IP và được phép hiển thị trong ứng dụng nội bộ; client vẫn từ chối các trường `user_hash` / `comment` ngoài contract.
- **Disclaimer**: Điểm rủi ro chỉ dùng để ưu tiên xem xét, không kết luận phá hoại.
- **Provisional**: Số liệu phục vụ từ Cassandra là tạm tính và tự làm mới định kỳ; bốn trang cũ giữ cách hiển thị hiện tại. Trang lịch sử có nhãn riêng về version, provenance, REPLAY fixture và coverage theo contract plan con 5.
