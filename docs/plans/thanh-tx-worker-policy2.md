Trạng thái: DONE · Owner: Thành · Reviewer: Final-Checker · Liên quan: BL-THANH-58

## Mục tiêu

Nghiệm thu worker policy 2: T_x không lùi, RecentChanges chỉ bù Gap đã xác nhận từ T_x trở đi; Kafka backlog chỉ chờ.

## Phạm vi / Không làm

Worker, state, coordinator và test trên DB tạm với đồng hồ giả gần T_x; không thay v1 hay bật LIVE, không coi fixture hoặc ACK là proof nguồn. API/dashboard và nối nguồn thật thuộc plan tổng.

## Các bước

- [x] Chốt draft contract worker cùng producer/consumer và review kỹ thuật độc lập; chưa xác nhận provenance/rollout LIVE.
- [x] Store policy 2 có version/guard, transaction đơn điệu, dedup/conflict/offset/generation; review kỹ thuật trên DB tạm, chưa gắn worker/LIVE.
- [x] Điều phối backlog/unknown/gap và bounds từ T_x, retention, không gọi RecentChanges ngoài Gap; review trên nguồn giả lập.
- [x] Attempt bền, pagination, receipt commit, crash/restart, stage và fence; review trên DB tạm.
- [x] Nghiệm thu worker/coordinator thật trên DB tạm với T_current giả gần T_x, hai wiki, crash/retention/dedup; review độc lập.
- [x] Cập nhật kết quả và [plan tổng](thanh-tx-continuity-worker.md); giữ phụ thuộc LIVE mở.

## Quyết định

- Không truy vấn RecentChanges trước T_x. T_x không lùi; dữ liệu đến muộn hợp lệ được hợp nhất, conflict chặn công bố.
- Interval bù tối đa 300 giây, không vượt Gap hay T_current. Nguồn quá retention giữ Gap và yêu cầu snapshot.
- Không chờ T_x tới đồng hồ thật. Test giả lập được ghi nhãn rõ, không chứng minh dữ liệu nguồn đầy đủ.

## Nhật ký

- 2026-11-30 — Nghiệm thu plan con phạm vi synthetic: accept_gap qua fake adapter độc lập, worker + DispatchGate thật xử lý enwiki/viwiki gap 650s thành 300/300/50, kiểm T_x/gap sau từng chunk, reopen sau chunk đầu, ba receipt; reviewer độc lập chạy đủ 5 suite 162 passed. Đã kiểm riêng process chết trước/sau commit, pagination, retention, dedup, backlog/unknown và conflict. Schema12 không có source/broker attestation thật, reader còn fail-closed; late invalidation chưa reconcile, stage/recovery và fencing LIVE chưa nghiệm thu. Không coi evidence này là LIVE hay source completeness.
- 2026-11-30 — Coordinator nhận gap xác nhận qua adapter độc lập DB, CAS ghi source + generation/fence; gap vẫn bền khi Kafka backlog/unknown, không dispatch. Review phát hiện job đang pending không refresh được sau Kafka progress → unknown; sửa refresh có CAS state/source/job/epoch/lease, không flight/conflict/invalidation, test worker thực + fake broker/evidence không SQL seed cho refresh. Reviewer độc lập 137 tests; suite 5 file v2 Kafka/integration/dispatch/store/worker 160 passed trên host. Evidence thật chưa có, schema12 reader còn fail-closed, late invalidation chưa có consumer reconciliation; không LIVE.
- 2026-11-30 — Prototype replan schema 11 sau reconnect: stopped proof epoch cũ và replan evidence epoch mới, giữ ancestry, T_x/fence, từ chối token cũ. Reviewer độc lập 124 tests; proof adapter source thật và physical stale-writer fence chưa có, không LIVE. Đang kiểm thử worker+DispatchGate thật với adapter giả tại boundary theo phạm vi plan con.
- 2026-11-30 — Prototype replan schema10: stopped/replan evidence fixture, tạo attempt mới/cursor đầu cùng transaction, giữ pages cũ; final commit đối chiếu revision đã thấy ở tổ tiên. Reviewer độc lập 115 tests; proof nguồn/dừng request thật và physical stale writer chưa có, replan đổi epoch sau reconnect còn blocked; đang xử lý test giả lập, không LIVE.
- 2026-11-30 — Prototype schema 9 lưu stopped evidence theo token/epoch/hash, atomically chuyển flight sang abandoned; thiếu/sai/stale proof giữ nguyên flight. Review độc lập 107 tests, reader và retry vẫn blocked; adapter thật chưa có và abandoned chưa có đường replan. Đang thiết kế attempt mới có fence, không tái dùng cursor/evidence cũ. Không dùng LIVE.
- 2026-11-30 — Review gate trước fetch phát hiện clock có thể hết lease trong snapshot/verifier/SQL; bổ sung lấy clock lại, kiểm epoch/lease và giữ flight trước fetch. Reviewer độc lập 74 tests worker/dispatch; sau recheck trước HTTP vẫn có race với upstream, source proof và recovery flight chưa có. Không dùng LIVE.
- 2026-11-30 — Nối Policy2Worker với DispatchGate và PageAdapter opt-in: flight bền trước fetch, không giữ transaction trong lúc fetch, pagination/dedup/commit synthetic; timeout hoặc epoch đổi giữ T_x/flight. Suite dispatch/store/worker 93 passed trên host, review độc lập 70 tests. Reviewer phát hiện clock lấy trước adapter/verifier có thể hết lease trước fetch hoặc ghi stage; đang sửa. Chưa có adapter Wikimedia/ACK thật, source có thể đổi ngoài snapshot và flight recovery chưa có; không LIVE.
- 2026-11-30 — Dispatch schema 8 thử nghiệm: page/rows/cursor/flight và final revision/minute/receipt/gap/T_x được commit theo transaction; source/completion adapter giả, chưa HTTP/LIVE. Review phát hiện conflict marker có thể rollback khi lease hết hoặc crash; thêm fence bền chặn 3 reader khi còn source/job/flight, reviewer độc lập 63 tests. Fencing chỉ bảo vệ reader policy2, có thể trả 503 suốt repair và chưa phải UI Gap; nguồn proof, recovery flight, Kafka writer và runtime integration vẫn mở.
- 2026-11-30 — DispatchGate opt-in đặt flight bền trong SQLite sau kiểm Tx/gap/epoch/backlog/lease/retention; schema mới reopen được, store v1 từ chối. Review độc lập 38 tests trước sửa source fingerprint; adapter evidence chỉ synthetic và TOCTOU nguồn còn mở, chưa HTTP/commit. Đang thêm finish_page transaction chung cho stage/cursor/receipt; schema prototype thay v5→v6 để từ chối cấu trúc cũ, không migrate LIVE.
- 2026-11-30 — Review worker policy2 + provider fixture bền: gap hai wiki 650 giây chia 300/300/50; `os._exit` thật trước/sau commit có revision, assert T_x/gap/receipt/revisions/minutes/conflicts/offset sau reopen, stage complete được resume không fetch lại. Reviewer độc lập 24 tests; suite store/worker policy2 + v1/Kafka/runner: 218 passed, 1 xfailed (stage reuse mode cũ). Source/epoch/retention vẫn fixture, provider production/marker provenance và stale stage writer chưa có; chưa kết luận pha điều phối hay plan con hoàn tất, chưa LIVE.
- 2026-11-30 — Worker policy2 opt-in mặc định không provider thì unknown; fixture durable policy2 thử backlog/unknown không gọi, Gap [T_x,end) chính xác microsecond, pagination/restart, epoch/lease/retention, receipt rollback. Review phát hiện stage giả/path/schema/duplicate và retention sau fetch; sửa fail-closed, reviewer 38 tests. Stage/source/retention chưa có provenance thật, provider hiện nằm trong test, chưa chứng minh coordinator production hay cho phép LIVE; đang nối worker/coordinator thật trên DB tạm.
- 2026-11-30 — Review store: reader observed-only kiểm app/schema/wiki/token/index trong read snapshot, index event_time không unique/partial, budget SQLite best-effort 5s; regression repoint/token, index giả và progress interrupt. Reviewer độc lập 23 tests; token không chứng minh provenance/chống writer ác ý, chưa benchmark enwiki hay gắn API/LIVE. Schema prototype cũ thiếu identity bị từ chối, không tự migrate.
- 2026-11-30 — Store policy2 schema v3 cô lập: microsecond nguyên, late revision giữ T_x, revision sai wiki bị từ chối trước mutation, conflict+generation transaction và offset giữ nguyên; invalidation chặn reader cũ. Reader observed-only đếm canonical cùng snapshot T_x/generation, không Full và không xóa invalidation; review độc lập 17 tests, chưa API/LIVE. Review yêu cầu index/budget trước demo 62M rows; đang bổ sung. Adapter v1 chưa cung cấp event_type; provenance/retention và repair chưa nối.
- 2026-11-30 — Producer/consumer review kỹ thuật: claim/dispatch kiểm start ≥ T_x, epoch/T_x stale không reuse receipt; evidence ngược trước T_x giữ T_x và fail-closed, không truy vấn lùi. API v1 giữ nguyên, policy mới đọc data/count/fence cùng snapshot; draft ghi tại contracts.md. Review agent không chứng minh proof nguồn hay cho phép LIVE.
- 2026-11-30 — Người dùng duyệt plan con; bắt đầu review producer/consumer, thử nghiệm tách biệt, không thay LIVE.

## Kết quả

Nghiệm thu **worker/coordinator trên DB tạm với adapter giả**: `.\.venv\Scripts\python.exe -m pytest -q ingestion/collector/tests/test_history_continuity_v2_kafka.py ingestion/collector/tests/test_history_continuity_v2_integration.py ingestion/collector/tests/test_history_continuity_v2_dispatch.py ingestion/collector/tests/test_history_continuity_v2_store.py ingestion/collector/tests/test_history_continuity_v2_worker.py` → `162 passed in 14.77s`; reviewer độc lập chạy lại 162 passed. Clock giả, fake Kafka/source và scope DB tạm; không là chứng cứ realtime hay nghiệm thu nguồn thật. Plan tổng tiếp tục ACTIVE cho source-backed ACK/identity, late invalidation, API/dashboard và rollout LIVE.
