Trang thai: ACTIVE - Owner: Thanh - Reviewer: Linh - Lien quan: BL-THANH-61

## Muc tieu

Uu tien dung LIVE that; chan phien REPLAY van hanh neu timestamp nguon trong doan da chon khong phu toi thieu sau thang lich.

## Pham vi / Khong lam

Sua replay/ va test cua Thanh. Khong mien kiem tra bang co runtime, khong thay timestamp/ID/payload, khong doi shared config/Compose hoac contract truoc review cua owner va producer/consumer.

## Cac buoc

- [x] Kiem tra timestamp nguon trong [start,end) va yeu cau do phu sau thang lich truoc khi khoi tao Kafka.
- [x] Them test boundary, du lieu thieu timestamp, doan record chon loc va bao dam tu choi truoc ket noi.
- [x] Cap nhat README Replay; giu fixture ngan chi trong test harness.
- [ ] Chuyen owner Trong viec dat mac dinh LIVE va cap nhat shared config/docs sau contract review.
- [x] Kiem chung suite Replay, config lien quan va lint.

## Quyet dinh

- Do phu la khoang tu timestamp nguon som nhat den muon nhat trong doan record duoc chon, tinh theo sau thang lich UTC; dong trong hoac timestamp khong hop le khong tao coverage.
- Unit-test fixture ngan khong phai phien REPLAY van hanh; khong them bypass flag vao CLI.

## Thay đổi shared đề xuất để owner duyệt

Phạm vi BL-THANH-61 dưới đây đã đối chiếu code ngày 2026-11-29; chưa áp dụng vào file của Trọng hoặc contract. Đây chỉ là đổi cách khởi chạy, giữ nguyên schema, timestamp/ID, watermark, cooldown API và retention Kafka.

| File | Thay đổi cụ thể |
|---|---|
| `.env.example`, `docker-compose.yml`, `shared/wikipulse_core/config.py` | Đổi lần lượt `PIPELINE_MODE=REPLAY`, `${PIPELINE_MODE:-REPLAY}`, `pipeline_mode: str = "REPLAY"` sang LIVE; môi trường người dùng cấu hình rõ REPLAY vẫn hợp lệ. Không ghi đè `.env` hoặc đổi mode tiến trình LIVE hiện có. |
| `tests/test_config.py` | Đổi test mặc định sang LIVE, giữ test từ chối mode sai và thêm/giữ evidence cấu hình REPLAY tường minh vẫn được chấp nhận. |
| `Makefile`, `scripts/wikipulse.ps1` | Lệnh up thông thường bật profile live và khởi động cả collector: `docker compose --profile live up -d --build api spark dashboard collector`. Đối chiếu up-full để không bỏ collector khi hướng dẫn dùng LIVE. Không tự chạy các lệnh này trên stack đang thu thập. |
| `README.md`, `docs/development.md` | Quick start dùng LIVE/collector, bỏ bước bắt buộc make replay và nhận định collector chưa triển khai. REPLAY ngoại lệ trỏ về replay/README.md với file nguồn thật tối thiểu sáu tháng lịch; không chép lại quy tắc gate. |
| `docs/contracts.md` | Sửa prose vận hành REPLAY mặc định và yêu cầu batch REPLAY 24 giờ theo yêu cầu LIVE-first/sáu tháng; giữ nguyên hợp đồng payload và phân biệt span với completeness. Producer/consumer xác nhận; không sửa lịch sử CP0 đóng băng. |

Kiểm chứng sau khi được phép áp dụng: test config + Replay; Compose config mặc định và profile live; xác minh collector nằm trong service graph và mode LIVE; kiểm tra cú pháp script PowerShell và lệnh Make. Không chạy smoke REPLAY fixture ngắn qua CLI vận hành để vượt gate; kiểm kê `scripts/smoke_test.py` với owner để chốt cách nghiệm thu phù hợp, giữ test harness tách biệt và không thêm bypass runtime.

## Nhat ky

- 2026-11-29 - Chuẩn bị bảng thay đổi shared BL-THANH-61 trong chính plan để owner duyệt, gồm defaults, test, entrypoint LIVE có collector và prose contract; không tạo file review song song. Xác minh CIM: worker enwiki child 20316, viwiki child 34976, API 18090 child 34744, dashboard 8510 child 28596 vẫn chạy đúng command. Log enwiki lúc 2026-11-28T20:19:48Z ghi T_x=2026-11-26T16:33:16Z; viwiki lúc 20:20:25Z ghi T_x=2026-11-28T05:48:16Z. Catch-up chưa xong; phần quyền sửa shared/contract vẫn chờ theo AGENTS.md, không coi tiến trình còn sống là evidence đầy đủ.
- 2026-11-29 - Tiep tuc BL-THANH-61: vi du Compose trong replay/README.md chon PIPELINE_MODE=REPLAY rieng cho process va nhac LIVE la nguon van hanh thuong; gate span ap dung tren range da chon. Shared defaults van REPLAY tai .env.example:2, docker-compose.yml:4, shared/wikipulse_core/config.py:11; tests/test_config.py dang ky vong REPLAY. README goc con quick start make replay/fixture ngan va noi collector chua trien khai; contracts.md con dong REPLAY mac dinh va batch REPLAY 24 gio. Can Trong + producer/consumer duyet dong bo cac diem nay; khong doi retention Kafka 24 gio vi do la quyen tach biet, khong phai span REPLAY.
- 2026-11-29 - Ghi nhan yeu cau LIVE-first va nguong REPLAY sau thang; doi chieu thay CLI chua validate span, con mac dinh LIVE thuoc shared config/Compose cua Trong.
- 2026-11-29 - Tai kiem tra code: CLI tinh span UTC theo thang lich tren cac record duoc chon va validate truoc khi tao KafkaProducer; regression boundary, timestamp thieu/sai, range loc va tu choi truoc ket noi da co. Replay README da mo ta gate sau thang va fixture ngan chi dung cho unit test. `pytest replay/tests/test_replay.py tests/test_config.py -q -p no:cacheprovider` -> 40 passed; `.venv\\Scripts\\ruff.exe check replay/replay_producer.py replay/tests/test_replay.py` -> All checks passed. Runtime API `18089` va `18090` tra `pipeline_mode=LIVE`, Cassandra ready. Shared defaults van thuoc Trọng; `docs/contracts.md` con dong kiem chung REPLAY 24 gio, can producer/consumer review truoc khi doi.

## Ket qua

Gate REPLAY sau thang da co implementation, README va test evidence. Chua hoan tat LIVE-first shared defaults va dong contract kiem chung 24 gio; cho owner Trọng va producer/consumer review theo BL-THANH-61. Runtime dashboard LIVE dang hien trong `@Browser`, nhung continuity catch-up la cong viec rieng va van chua duoc nghiem thu toi hien tai.
