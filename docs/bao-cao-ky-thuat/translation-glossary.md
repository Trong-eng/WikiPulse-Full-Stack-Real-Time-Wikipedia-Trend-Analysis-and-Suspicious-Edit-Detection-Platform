# WikiPulse Report — Translation Glossary

Status: updated with the author's feedback on the §4.3.2 pilot. Other proposed terms remain subject to review against the source.

Use American English and keep terms consistent throughout the report. Terms are preferred translations, not mandatory word-for-word replacements. Use lowercase in running text unless the term is a proper name, an acronym, a literal UI label, or a code identifier. Confirm current implementation names before applying project-specific terms.

## 1. Data collection and stream processing

| Vietnamese term | Preferred English | Usage notes |
|---|---|---|
| Luồng dữ liệu | data stream | Use event stream when specifically discussing events. |
| Sự kiện | event | Not every event represents an edit or revision. |
| Thu thập dữ liệu | data collection | General collection activity; use data ingestion for entry into the processing pipeline. |
| Tiếp nhận dữ liệu vào hệ thống | data ingestion | Use in pipeline and ingestion architecture contexts. |
| Bộ thu thập dữ liệu | collector | Use `Collector` only for a named component or diagram label. |
| Dữ liệu thô | raw data | Preserve Bronze/Silver layer names. |
| Tầng Bronze | Bronze layer | Capitalize Bronze. |
| Tầng Silver | Silver layer | Capitalize Silver. |
| Chuẩn hóa dữ liệu | data normalization | Verb: normalize data. |
| Hợp nhất dữ liệu | data merging | Prefer the verb merge in prose. |
| Loại bỏ dữ liệu trùng lặp | deduplication | Verb: remove duplicate records or deduplicate. |
| Dữ liệu đến muộn | late-arriving data | Do not confuse with delayed processing of a backlog. |
| Dữ liệu chờ xử lý | backlog | Use Kafka backlog when appropriate. |
| Thời gian sự kiện | event time | Preserve `event_time` as an identifier. |
| Thời gian xử lý | processing time | Preserve field names such as `processed_at`. |
| Thời gian tiếp nhận | ingestion time | Preserve `ingested_at` if used. |
| Cửa sổ thời gian | time window | Use tumbling or sliding window only when the source specifies it. |
| Cửa sổ trượt | sliding window | Do not conflate window length with slide interval. |
| Bước trượt | slide interval | |
| Tổng hợp dữ liệu | data aggregation | Verb: aggregate data. |
| Mốc watermark | watermark | Do not use as a synonym for the project-specific boundary $T_x$. |
| Xử lý theo thời gian thực | real-time processing | Use in real time as an adverbial phrase. |
| Xử lý luồng | stream processing | |
| Phân vùng Kafka | Kafka partition | Use partition after introduction. |
| Vị trí bản ghi Kafka | Kafka offset | Distinguish from Wikimedia source offset. |
| Offset nguồn Wikimedia | Wikimedia source offset | Preserve source and partition context. |
| Hệ số nhân bản | replication factor | |
| Thời hạn lưu trữ | retention period | |
| Topic đầu vào | input topic | Preserve the literal topic name. |
| Tiến độ xử lý / checkpoint | processing checkpoint | Specify Spark checkpoint or Kafka worker checkpoint as appropriate. |
| Khởi động lại | restart | |
| Sự kiện Canary | canary event | A stream-monitoring event, not a real edit. Preserve the exact filter identifier. |
| Băm thông tin định danh | hash identifying information | Do not say encrypt for hashing. |
| Giá trị salt | salt | Keep the established cryptographic term. |
| Giả danh hóa | pseudonymization | Do not replace with anonymization unless the source establishes it. |
| Nội dung tóm tắt chỉnh sửa | edit summary | Use original edit summary where needed. |

## 2. Historical data and data continuity

| Vietnamese term | Preferred English | Usage notes |
|---|---|---|
| Dữ liệu lịch sử | historical data | |
| Bộ dữ liệu lịch sử đã công bố / bộ dữ liệu lịch sử cố định | fixed historical dataset | Use published historical dataset when emphasizing publication, not a different dataset by default. Preserve the UI label `Publication`. |
| Dữ liệu trực tiếp | live data | Use lowercase in ordinary prose. Preserve `LIVE` for the named operating mode. |
| Tính liên tục của dữ liệu | data continuity | Describe the continuity of the records. Use verified data continuity when referring to an interval that has passed the project's verification procedure. |
| Mốc xác nhận tính liên tục | data continuity boundary ($T_x$) | `[T_{\mathrm{start}},T_x)` is the interval for which WikiPulse has verified continuity under its procedure. This definition concerns the interval, independent of service uptime. |
| Kho theo dõi revision | revision tracking store | Distinguish from Cassandra analytics storage and the fixed historical dataset. |
| API theo dõi revision | revision tracking API | Keep endpoint paths unchanged. |
| Tiến trình theo dõi revision | revision tracking worker | Generic role, not a new component identifier. |
| Tiến trình đọc Kafka | Kafka reader | Use Kafka worker when referring to the named `kafka` worker. |
| Worker `kafka` | Kafka worker | Keep `kafka` when referring to the actual identifier. |
| Tiến trình bổ sung dữ liệu / worker `repair` | repair worker | Keep `repair` when referring to the actual identifier. |
| Khoảng gián đoạn | gap | Use lowercase in prose. Use `Gap` only for the formal status or dashboard label. |
| Bổ sung dữ liệu bị thiếu / khôi phục Gap | gap recovery | Use backfill when specifically describing historical or missing records being filled. |
| Bổ sung dữ liệu khi khởi tạo | initial backfill | |
| Đối soát dữ liệu | data reconciliation | Prefer reconcile the data in prose. |
| Đối chiếu bản ghi | cross-check records | When matching records across sources, use match records by wiki code and revision ID. Use compare or verify when that is the specific action. |
| Xác nhận tính liên tục | verify data continuity | Use verification as the noun. |
| Kiểm tra tính liên tục | continuity checks | Use according to WikiPulse's continuity checks when describing what Full establishes. |
| Lượt xử lý bổ sung dữ liệu | recovery cycle | Use next recovery cycle for a subsequent attempt to resolve a gap. |
| Cập nhật / tăng mốc $T_x$ | advance $T_x$ | Only for a forward movement; use update for other state changes. |
| Giữ nguyên mốc $T_x$ | keep $T_x$ unchanged | |
| Độ trễ của mốc $T_x$ | continuity lag | Distinguish from event-processing latency and Kafka consumer lag. |
| Revision ghi nhận | recorded revision | A recorded revision alone does not prove completeness. |
| Phiên kết nối SSE | SSE session | |
| Mất kết nối SSE | SSE disconnect | Use disconnect as a verb or noun, or disconnection when natural. |
| Kết nối lại SSE | SSE reconnection | Verb: reconnect. |
| Đoạn ngay trước khi SSE ngắt | interval before the SSE disconnect | Prefer explicit phrasing over unexplained tail jargon. |
| Đọc tiếp từ vị trí đã lưu | resume from the saved position | Preserve `Last-Event-ID` if discussing the protocol. |
| Xác nhận của Kafka | Kafka acknowledgment (ACK) | Use ACK after introducing the term. |
| Sổ theo dõi ACK | ACK ledger | Not the Kafka message store. |
| Mốc ACK cuối | last ACK | |
| Bản ghi xác nhận | verification record | Use supporting evidence where discussing evidence generally, not a particular row. |
| Dữ liệu chưa đủ căn cứ xác nhận | data not yet verified | Do not automatically label it missing data. |
| Giao dịch cơ sở dữ liệu | database transaction | |
| Khóa dòng | row lock | |
| Thời gian chờ khóa | lock wait time | |
| Ghi nhận tiến độ | record progress | Preserve the relevant checkpoint or state identifier. |

### Formal status labels and source names

| Status | Meaning in the report |
|---|---|
| `Full` | WikiPulse has verified continuity for the interval under its procedure. The upstream source may still be missing data. |
| `Data` | WikiPulse has recorded revisions after $T_x$. Continuity across the interval has yet to be verified. |
| `Gap` | Information is insufficient to verify continuity or an interruption was recorded. The interval may still contain recorded revisions. |

### English notation for backfill

| Vietnamese notation | Approved English notation | Meaning |
|---|---|---|
| `t_{\mathrm{kết}}` | `t_{\mathrm{end}}` | Exclusive end of the backfill query. |
| `t_{\mathrm{cuối\ Gap}}` | `t_{\mathrm{gap,end}}` | End of the gap being handled. |

Keep $T_x$, $T_{\mathrm{start}}$, and $T_{\mathrm{current}}$ as written. Apply the English subscripts wherever the same variables are defined or referenced.

### Source names and identifiers

Use these established names: Wikimedia EventStreams, MediaWiki History, RecentChanges API, Apache Kafka, Apache Spark, Apache Cassandra, SQLite, PostgreSQL, Amazon EKS, Kubernetes, Docker Compose, Traefik, HAProxy, FastAPI, and Streamlit. Do not add a product prefix to a name if the source context does not require it. Introduce abbreviations only when useful.

Preserve `enwiki`, `viwiki`, `LIVE`, `REPLAY`, `codfw`, `eqiad`, `kafka`, `repair`, API endpoints, table names, database fields, and other literal identifiers exactly. Preserve actual dashboard labels, including `Overview`, `Trending`, `Revision History`, `Continuity`, and `Publication` where used; confirm them against the latest report or interface.

## 3. Wikipedia edits, scoring, and machine learning

| Vietnamese term | Preferred English | Usage notes |
|---|---|---|
| Lượt chỉnh sửa | edit | An editing action; distinguish from revision. |
| Phiên bản bài viết | revision | A version of a page. |
| Người chỉnh sửa | editor | |
| Người tuần tra | patroller | Use reviewer for the person evaluating a sample rather than a Wikipedia patroller. |
| Không gian tên bài viết | article namespace | Use main namespace if that is the source's precise terminology. |
| Chỉnh sửa đáng ngờ | suspicious edit | Not necessarily vandalism. |
| Chỉnh sửa cần kiểm tra / cần xem xét | edit requiring review | Natural prose may use edit that requires review. |
| Hành vi phá hoại | vandalism | Not a synonym for suspicious or reverted edit. |
| Chỉnh sửa đã hoàn tác | reverted edit | Apply the report's exact operational definition. |
| Hoàn tác | revert | Noun: revert or reversion, depending on sentence. |
| Khôi phục nội dung | restore content | Distinguish exact restoration from partial undo when relevant. |
| Điểm ưu tiên kiểm tra | review priority score | Use score after the term has been introduced. |
| Điểm xu hướng | trend score | |
| Phương pháp tính điểm | scoring method | |
| Phương pháp dựa trên quy tắc | rule-based method | |
| Ngưỡng điểm | score threshold | |
| Xếp hạng chỉnh sửa | rank edits | Noun: edit ranking. |
| Khả năng xếp hạng | ranking performance | |
| Độ thay đổi kích thước | size change | Preserve the definition and units. |
| Mức thay đổi tương đối | relative change | |
| Số byte thay đổi | change in bytes | Preserve sign and absolute-value distinctions. |
| Học có giám sát | supervised learning | |
| Học không giám sát | unsupervised learning | |
| Phát hiện bất thường | anomaly detection | Not automatically vandalism detection. |
| Đặc trưng | feature | |
| Nhãn | label | |
| Mô hình hồi quy logistic | Logistic Regression | Use the established method label in tables; logistic regression in general prose. |
| Isolation Forest | Isolation Forest | Preserve the method label. |

## 4. Experimental evaluation

| Vietnamese term | Preferred English | Usage notes |
|---|---|---|
| Đánh giá thực nghiệm | experimental evaluation | |
| Lượt đánh giá | evaluation round | |
| Cửa sổ đánh giá | evaluation window | Specify 15-minute window where applicable. |
| Danh sách Top 20 | Top 20 list | “the 20 highest-ranked edits” is natural on first use. |
| Vị trí trong danh sách Top 20 | Top 20 ranking position | Distinguish from a unique reviewed edit. |
| Mẫu đánh giá | evaluation sample | |
| Chỉnh sửa khác nhau | unique edits | Use after deduplication or merging lists. |
| Rà nội dung / đánh giá nội dung | content review | Verb: review the edit content. |
| Trợ lý đánh giá | AI reviewer | Use only if the source establishes that reviewers are AI assistants. Otherwise use reviewer or assistant as appropriate. |
| Gán nhãn | labeling | Verb: label. |
| Lượt rà ẩn điểm | review with scores hidden | Prefer an explicit description over unexplained blind-review jargon. |
| Mức độ đồng thuận | agreement | Use agreement rate for a proportion; not accuracy. |
| Mẫu chung | samples reviewed by both reviewers | |
| Chưa đủ căn cứ | insufficient evidence | Content-review label; distinguish from unknown revert status. |
| Chưa xác định | undetermined | For an unknown status, preserve the reported label and denominator treatment. |
| Chỉnh sửa hợp lý | reasonable edit | Confirm the exact label used in the current report. |
| Tập huấn luyện | training set | |
| Tập xác thực | validation set | |
| Tập kiểm thử | test set | |
| Giá trị khởi tạo ngẫu nhiên | random seed | Preserve the value. |
| Cửa sổ dự phòng | replacement window | If not actually substituted, use fallback window; verify the sampling procedure. |
| Tỷ lệ hoàn tác | revert rate | State the denominator and handling of undetermined labels. |
| Precision | precision | Use the reported positive class. |
| Recall | recall | Use the reported positive class. |
| Average Precision | Average Precision (AP) | Introduce AP once. Do not conflate AP with precision@20 or classification accuracy. |
| Giới hạn của thử nghiệm | experimental limitations | |
| Khoảng chênh lệch có thể xảy ra | possible difference range | Do not call it a confidence interval unless the method establishes that. |

## 5. Infrastructure and operation

| Vietnamese term | Preferred English | Usage notes |
|---|---|---|
| Kiến trúc hệ thống | system architecture | |
| Môi trường cục bộ | local environment | |
| Môi trường triển khai | deployment environment | |
| Triển khai | deployment | Verb: deploy. |
| Cụm Kubernetes | Kubernetes cluster | |
| Node điều khiển / mặt phẳng điều khiển | control plane | Use control plane node only for a specific node. |
| Node xử lý / worker node | worker node | Infrastructure, not the Kafka or repair worker process. |
| Tiến trình xử lý | processing worker | Use the actual named role whenever known. |
| Lưu trữ bền vững | persistent storage | |
| Ổ đĩa / vùng lưu trữ | storage volume | Preserve PVC/PV distinctions if specified. |
| Sao lưu | backup | |
| Khôi phục từ bản sao lưu | restore from backup | Not automatically failover. |
| Khả năng sẵn sàng cao | high availability | Do not add this claim without evidence. |
| Độ trễ xử lý | processing latency | |
| Tốc độ xử lý | processing throughput | Use processing rate when units are records per minute. |
| Theo dõi trạng thái hệ thống | system monitoring | Preserve `System Status` as a UI label if present. |

## 6. Glossary maintenance

New terms and changes should be reviewed before being applied throughout the document. Keep ambiguous entries in `translation-progress.md` until a preferred translation is agreed. Do not silently rename components or change source definitions.
