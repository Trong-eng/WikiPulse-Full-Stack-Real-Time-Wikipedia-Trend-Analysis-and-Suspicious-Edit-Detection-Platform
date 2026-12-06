Trạng thái: DONE · Owner: Thành · Reviewer: tự review · Liên quan: BL-THANH-76, BL-THANH-75

## Mục tiêu

Repair dùng một luồng RecentChanges khi LIVE dừng ở T_x. Cả hai wiki Ohio tự vượt điểm chặn ngày 04/12/2026 lúc 13:23:35.098375 UTC, qua mốc kết nối lại 13:23:36.843599 UTC rồi tiến thêm ít nhất hai lần.

## Phạm vi

Worker repair và PostgreSQL trên Ohio. Giữ receipt và biên SSE gốc, image Kafka, API và dashboard.

## Các bước

- [x] Sửa worker, commit PostgreSQL và tài liệu.
- [x] Kiểm thử local, gồm Kafka song song, restart, retry và commit an toàn.
- [x] Triển khai viwiki rồi enwiki. Lưu bằng chứng PostgreSQL, API và log cho từng wiki.

## Quyết định

Mỗi tác vụ cố định tối đa năm phút từ T_x, cách thời gian PostgreSQL ít nhất 120 giây. Giữ biên SSE và bằng chứng cũ. Dùng PostgreSQL làm nơi điều phối, giữ nguyên image Kafka và API.

## Nhật ký

- 2026-12-06 — Xác nhận repo chính và phạm vi sửa. Dùng đường LIVE kiểm tra nhanh trước, sau đó dùng RecentChanges. Chế độ chung tránh chạy lại phép quét Kafka dài trong pod repair.

- 2026-12-06 — Kiểm thử PostgreSQL cô lập xong. Image repair đã qua kiểm tra import và CLI migration.

- 2026-12-06 — Ohio sao lưu từng schema, chạy Job migration rồi lần lượt cập nhật viwiki và enwiki. PostgreSQL, API LIVE và log cho thấy cả hai wiki vượt biên và tự tiến ít nhất hai lần tiếp theo.

- 2026-12-06 — Trước khi commit, đồng bộ thời điểm ACK giả với đồng hồ PostgreSQL trong fixture để kiểm thử ổn định qua chênh lệch đồng hồ giữa máy và container.

## Kết quả

- Local chạy với `WIKIPULSE_TEST_PG_DSN` trỏ tới PostgreSQL cô lập. Từ gốc repo, chạy:
  `python -m pytest ingestion/collector/tests/test_history_pg_frontier_repair.py -q`.
- Bộ hồi quy repair, Kafka, RecentChanges và collector trả `207 passed, 3 skipped`.
  Các ca mới kiểm tra LIVE ưu tiên, pagination qua restart, giữ T_x khi gặp xung đột, hợp nhất Kafka đến sau và lưu lại tác vụ cũ trước rollout.
- Ohio, hai wiki cùng đi từ `13:23:35.098375` tới `13:28:35.098375` UTC ngày 04/12/2026
  trong lần commit đầu. Cả hai tự tiến thêm ít nhất hai lần. Mẫu cuối khi đối chiếu ngày 06/12:

  | Wiki | T_x ngày 04/12 (UTC) | Revision trong 5 phút đầu | Revision History LIVE |
  | --- | --- | ---: | --- |
  | viwiki | 14:30:39.870797 | 10 | HTTP 200 · full |
  | enwiki | 13:35:39.322226 | 655 | HTTP 200 · full |

  Revision trong bảng khớp giữa PostgreSQL và API. Checkpoint ba partition của mỗi wiki
  đều tăng, số xung đột và lỗi trước T_x bằng 0. Biên SSE gốc vẫn được lưu.
- Image repair `sha256:ddcd4d35a787681bdaf515adf5f333159df29bf7f1e8b681ce22016c2490dd03`.
  Trên context Ohio, chạy `kubectl -n wikipulse logs deploy/<wiki>-continuity-workers -c repair --timestamps`
  để đối chiếu `frontier_rc_committed` và `advanced` với receipt trong
  `policy2_frontier_rc_windows` của schema `wp_shadow_p4_<wiki>_20261204`.
  Để kiểm lại API, chọn Revision History → Continuity và nhập khoảng UTC
  `2026-12-04T13:23:35.098375Z` đến `2026-12-04T13:28:35.098375Z`.
  Evidence của đợt triển khai ở `artifacts/ohio-repair-recentchanges-20261206/`.
- T_x vẫn đang xử lý phần dữ liệu sau ngày 04/12. Nghiệm thu xác nhận cơ chế tự vượt
  điểm chặn và tiếp tục tiến.
