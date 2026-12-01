# AGENTS.md — quy trình làm việc WikiPulse

Áp dụng cho mọi thành viên và mọi AI agent (Codex đọc file này; Claude Code đọc qua `CLAUDE.md`). Mục tiêu: ai mở repo cũng biết việc gì đã làm, việc gì còn treo, và mỗi chủ đề được ghi ở đúng một file. File này chỉ chứa quy tắc. Lệnh chạy, contract, tiến độ nằm ở các file trong bản đồ docs bên dưới.

## 1. Đọc trước khi làm

[plans.md](plans.md) → [docs/checkpoints.md](docs/checkpoints.md) → [docs/backlog.md](docs/backlog.md) (mục của bạn và "Cần nhóm quyết định") → [docs/contracts.md](docs/contracts.md) → README của module sắp sửa → plan của việc đó trong `docs/plans/`.

Khi các file mâu thuẫn nhau:
- Về quy trình (cách ghi docs, plan, backlog, branch): `AGENTS.md` > `docs/development.md` / `README.md`.
- Về kỹ thuật: `contracts.md` > `checkpoints.md` > plan của từng việc; `plans.md` là khung tổng.

Làm theo bên có ưu tiên cao hơn, đồng thời ghi item backlog cho owner của file thấp hơn. Nếu mâu thuẫn liên quan **contract**, người viết code đối chiếu yêu cầu và contract, cập nhật contract khi cần và tự review thay đổi trước khi code; hỏi người dùng khi chưa đủ thông tin để quyết định.

## 2. Quy trình một việc

1. **Tìm việc**: việc có lịch nằm trong checkpoints; việc chưa có lịch nằm trong backlog. Nếu việc đã có item thì ghi ID item đó vào plan.
2. **Plan trước khi code**: mở hoặc tạo plan (mục 3). Việc nhỏ (sửa typo, fix một dòng, chạy lại test) chỉ cần thêm một dòng Nhật ký vào **plan đang làm**. "Plan đang làm" là plan ACTIVE/REVIEW gần nhất của bạn liên quan tới việc đó; nếu không có thì dùng một file duy nhất `docs/plans/<owner>-misc.md`. Không có việc nào được bỏ qua bước ghi chép.
3. **Làm và kiểm chứng**: test trước, rồi chạy lại các lệnh trong README/development. Evidence phải là lệnh và output tái hiện được.
4. **Docs cùng PR**: chạy checklist ở mục 5. Docs lệch code là lỗi, xử lý như bug.
5. **Đóng vòng**:
   - Cập nhật trạng thái các item backlog mà bạn là owner. Thêm item cho việc phát sinh mà chưa làm.
   - Nếu checkpoint đổi trạng thái, ô Evidence chỉ ghi link tới plan.
   - Điền mục Kết quả trong plan.

## 3. Plan

- **Khi nào tạo file mới**: việc là một checkpoint item; hoặc việc đổi contract hay config dùng chung; hoặc việc kéo dài hơn một phiên làm việc. Các trường hợp còn lại ghi vào Nhật ký của plan đang làm.
- **Tên file**: `docs/plans/<ID>.md` cho checkpoint item (ví dụ `W1-THANH-01.md`). `docs/plans/<owner>-<slug>.md` cho việc ngoài checkpoint, lộ trình cá nhân, hoặc `<owner>-misc.md`. Một việc chỉ có một plan; không tạo file theo ngày hay theo phiên.
- **Template** (gói trong một màn hình; lộ trình cá nhân chỉ bắt buộc có dòng đầu):
  - dòng đầu: `Trạng thái: ACTIVE | REVIEW | BLOCKED | DONE · Owner · Reviewer · Liên quan: <ID checkpoint/BL>` (ACTIVE tương ứng IN_PROGRESS của checkpoint);
  - các mục: `## Mục tiêu` · `## Phạm vi / Không làm` · `## Các bước` (checkbox) · `## Quyết định` (quyết định chờ nhóm thì link item BL) · `## Nhật ký` (`- YYYY-MM-DD — việc — PR/commit`) · `## Kết quả` (evidence, lệnh tái hiện).
- **Vòng đời**: khi checkpoint DONE thì plan chuyển DONE và giữ nguyên, không xóa. Sửa về sau thì thêm dòng Nhật ký mới.

## 4. Bản đồ docs — mỗi chủ đề một nơi

`docs/` có hai tầng:
- **Tầng chung** (gốc `docs/` và `docs/plans/`): tài liệu nhiều người cùng sửa, hoặc là nguồn chuẩn mà module khác làm theo (plan, checkpoints, backlog, contract, kiến trúc, …).
- **`docs/<owner>/`**: tài liệu do một người viết và chịu trách nhiệm, chỉ owner sửa. `<owner>` là tên không dấu viết thường, giống tiền tố branch: `trong`, `thanh`, `linh`, `nhan`, `manh`. File đặt phẳng trong folder, tên kebab-case, ví dụ `docs/thanh/ingestion-spike.md`.

| Chủ đề | File / pattern | Owner |
|---|---|---|
| Kế hoạch tổng, phân công 4 tuần | `plans.md` | Trọng |
| Tổng kết tiến độ tuần gửi cấp trên (đóng băng sau khi gửi; chỉ tóm tắt và link tới checkpoints/plan) | `tong-ket-<N>.md` (root, `<N>` là số tuần) | Trọng (hoặc người Trọng giao tổng hợp tuần đó) |
| Việc có lịch, trạng thái, link evidence | `docs/checkpoints.md` | owner từng dòng; Trọng tổng hợp |
| Việc chưa có lịch, quyết định chờ chốt, nợ kỹ thuật, phát hiện cross-team, sau MVP | `docs/backlog.md` | người tạo item / owner item |
| Contract giữa module, kể cả bản nháp | `docs/contracts.md` (nháp: sửa thẳng trên PR draft) | producer + consumer |
| Kiến trúc, luồng dữ liệu, data dictionary | `docs/architecture.md`, `docs/data-flow.md`, `docs/data-dictionary.md` | Trọng; owner module sửa phần của mình |
| Setup, lệnh chạy, branch, ownership | `README.md`, `docs/development.md` | Trọng |
| Lịch sử nghiệm thu CP0 (đóng băng) | `docs/trong/verification.md`, `docs/trong/implementation-log.md` | Trọng |
| Plan, nhật ký, kết quả từng việc | `docs/plans/<ID>.md`, `docs/plans/<owner>-<slug>.md` | owner |
| Tài liệu riêng của một người: spike (`<chủ-đề>-spike.md`), ghi chú thiết kế, nghiên cứu, đo đạc. Không dùng cho plan, nhật ký, review, trạng thái, contract hay lệnh chạy/flags (đã có chỗ riêng) | `docs/<owner>/<chủ-đề>.md` | `<owner>` |
| Cách chạy, flags, giới hạn của module | `<module>/README.md` (kể cả thư mục con, ví dụ `storage/cassandra/README.md`) | owner module |
| Báo cáo LaTeX (sau khi merge branch `nhan/bao-cao-ky-thuat`) | `docs/bao-cao-ky-thuat/` | Nhân; mỗi owner viết mục của mình |
| Quy trình cho người và agent | `AGENTS.md`, `CLAUDE.md` (chỉ `@AGENTS.md`) | Trọng |

**Gốc hay folder riêng**:
- Plan, backlog, checkpoint và contract **luôn** ở tầng chung, kể cả khi chỉ một người làm, vì các file khác link tới chúng theo ID.
- Phần của bạn trong một file chung (ví dụ mục ingestion trong `architecture.md`) thì sửa ngay trong file chung, không tách ra folder riêng.
- Tài liệu riêng mà module khác bắt đầu phụ thuộc (code hoặc test làm theo nội dung đó) thì chuyển lên tầng chung hoặc gộp vào file chung, sửa link và bảng trong cùng PR. Chỉ được trích số liệu làm `Nguồn:` trong backlog thì chưa tính là phụ thuộc. Link nằm trong file của người khác thì mở item backlog cho owner.
- Không tạo sẵn folder rỗng; folder ra đời cùng file đầu tiên.

**Tạo file `.md` mới**:
- Trước khi tạo, tìm trong bảng trên. Nếu chủ đề đã có file thì ghi vào file đó.
- Chỉ tạo file mới khi khớp một pattern có sẵn trong bảng; khi đó không cần sửa AGENTS.md.
- Một *loại* tài liệu mới, hoặc một file nằm ngoài các pattern, phải thêm dòng vào bảng này **trong cùng PR**.
- Ghi chú cá nhân không commit: Claude Code dùng `CLAUDE.local.md`. Codex không có file tương đương, nên để ngoài repo.

## 5. Checklist "docs theo kịp code" (mỗi PR)

- [ ] Đổi flag, lệnh chạy, exit code, biến môi trường → sửa README của module (và `.env.example` nếu là biến mới; file này do Trọng quản lý, mở item backlog nếu không phải bạn).
- [ ] Đổi schema, payload, API hay hành vi mà module khác dùng → sửa `docs/contracts.md`; người viết code tự review thay đổi và ảnh hưởng tới các module liên quan.
- [ ] Đổi luồng dữ liệu hoặc thêm thành phần → sửa architecture/data-flow, hoặc mở item cho Trọng.
- [ ] Plan có Nhật ký + Kết quả; checkpoint chỉ link tới plan.
- [ ] Backlog: đóng item đã xử lý (`DONE (PR #…)`), thêm item phát sinh.
- [ ] Không chép cùng một nội dung sang nhiều file. Ghi ở một chỗ, các chỗ khác link tới.

## 6. Quy tắc cứng

- **Nguồn chạy demo**: ưu tiên chạy LIVE bằng dữ liệu thật. Chỉ chuyển sang REPLAY khi có khó khăn hoặc nhu cầu kiểm thử đặc thù; mỗi lần chạy REPLAY phải dùng dữ liệu phủ ít nhất 6 tháng. Fixture unit test không phải một phiên chạy REPLAY.
- **Ownership**: chỉ sửa file thuộc module của mình và folder `docs/<owner>/` của mình (xem bảng ownership trong `README.md`/`docs/development.md`). Thấy file của người khác sai hoặc lệch: thêm item backlog vào mục của owner, không tự sửa.
- **Review**: người viết code tự review thay đổi của mình, kể cả contract và ảnh hưởng tới các module liên quan.
- **DONE**: chỉ đánh DONE khi có evidence chạy lại được. Không đánh DONE thay người khác.
- **Privacy**: ứng dụng nội bộ và bản demo công khai được phép hiển thị tên người dùng hoặc IP khi cần phân tích theo yêu cầu của người dùng. Không commit username/IP thật vào docs, fixture hay log; dữ liệu LIVE muốn commit phải được pseudonymize và có test chặn lộ. Việc cho phép hiển thị không tự thay đổi các trường dữ liệu hay contract hiện có.
- **Git**: AI agent không commit hay push khi người dùng chưa cho phép. Branch đặt tên `<owner>/<ID>-<slug>`, ví dụ `thanh/w2-thanh-01-sse-collector`. Mỗi PR làm một việc có đầu ra kiểm thử được.

## 7. Không làm

- Không tạo file nháp, file review hay file log song song với file đích. Ví dụ: `contracts-w2-draft.md` thay vì sửa `contracts.md`; `xxx-review.md` thay vì plan của checkpoint.
- Không đưa trạng thái tiến độ, lệnh chạy hay nội dung contract vào AGENTS.md; những thứ này link sang file tương ứng.
- Không xóa hay viết lại item backlog, dòng checkpoint hoặc Nhật ký của người khác. Chỉ thêm ghi chú. Ngoại lệ: owner của item backlog được đổi trạng thái và `Lịch:` (xem quy tắc trong `docs/backlog.md`).
