# Chuẩn bị nguồn Delta cho đường AI Search có điều kiện

Notebook `notebooks/retrieval_delta_source.py` dựng một bảng Delta **do dự án sở hữu**, chứa đúng các đoạn đã được allowlist và xác minh từ snapshot retrieval S02. Bảng này là nguồn cho một Delta Sync index tiềm năng; notebook không tạo endpoint, không tạo index, không sync, không gọi embedding và không truy vấn AI Search. Nó cũng không đọc Volume thay cho index và không sửa manifest, file corpus hay bảng S02.

> **Trạng thái bằng chứng:** mã, notebook và **11 test mới** đã chạy local; **74 test retrieval liên quan** đạt trong lần kiểm cuối. Notebook **chưa được chạy trên Databricks** trong bước chốt thiết kế này; phần runtime sau đó được ghi riêng trong [T12 gap-closure](../artifacts/sprint-3/s03-t12/gap-closure.md) (đã [review PASS](../artifacts/sprint-3/s03-t12/gap-review.md)). Bảng/index/endpoint và bốn dry-run guard đã được quan sát ở T12, nhưng bước thiết kế này không thực hiện ghi; CDF, quyền, quota, runtime identity và khả năng native khi ấy chưa được xác minh.

## Ranh giới và điều kiện tiên quyết

- Chỉ ghi vào `ai_incident_commander.gold_layer.retrieval_chunks_*`. Catalog/schema khác hoặc tên ngoài prefix bị từ chối (`TARGET_OUT_OF_SCOPE`, `TARGET_NOT_OWNED`).
- Đầu vào duy nhất là `VerifiedSnapshot` từ bước [đọc snapshot](retrieval-snapshot.md): manifest đúng `(batch_id, manifest_version)`, kind allowlist, URI cố định và bytes khớp `content_sha256`. Snapshot `PARTIAL` bị từ chối (`SOURCE_SNAPSHOT_PARTIAL`) vì nguồn index phải đầy đủ.
- Chỉ chunk đã qua [chunking](retrieval-chunking.md) và [chiếu metadata](retrieval-metadata.md) mới được dùng; span/hash/metadata được kiểm lại lần nữa trước khi thành row.
- Mặc định notebook là **dry run**: `dry_run = true`, `authorize_write = false`. Muốn ghi bảng phải đổi cả hai switch; ghi index/sync/query vẫn là bước riêng ở T12 sau checkpoint, sync mã và guard runtime.
- [Preflight T01](../artifacts/sprint-3/s03-t01/summary.md) mới chỉ đọc metadata. Hai endpoint `ONLINE` và các index thuộc catalog khác dự án **không** phải tài nguyên của dự án; không xóa, không sửa, không sync và không query chúng.
- Người dùng đã chọn tạm dùng một endpoint hiện có cho index riêng ở T12. Tên endpoint là **cấu hình đầu vào**, không phải bằng chứng quyền, quota hay index đã sẵn sàng; endpoint riêng chỉ được tạo nếu người dùng/quota cho phép và có authorization ghi rõ. Không có thao tác endpoint nào trong T09.

## Cột nguồn tối thiểu

Bảng có 30 cột, dưới giới hạn 50 cột mỗi index. Mỗi cột chỉ tồn tại để tìm kiếm, lọc scope hoặc truy nguồn; không có nhãn evaluator, expected evidence, rubric hay `ingested_at_utc`.

| Nhóm | Cột | Vai trò |
| --- | --- | --- |
| Khóa | `unit_id` | Khóa chính duy nhất, sinh từ `unit_key` của hợp đồng chứng cứ. |
| Nội dung tìm kiếm | `chunk_text`, `chunk_text_sha256` | Text lấy lại từ đúng span đã xác minh; hash để kiểm lại, không tin một trường text rời. |
| Lọc scope | `document_kind`, `service_id`, `topic`, `valid_from_utc`, `valid_to_utc`, `source_available_at_utc` | Ứng viên theo kind/service/topic và as-of; `service_id = NULL` giữ nghĩa "không gắn service". |
| Phiên bản | `document_version`, `manifest_version`, `source_version`, `unit_config_sha256`, `snapshot_sha256`, `content_sha256` | Phân biệt revision nội dung, version bản ghi, version snapshot và cấu hình đoạn. |
| Truy nguồn | `document_id`, `uri`, `byte_start`, `byte_end`, `line_start`, `line_end`, `section_path`, `source_name`, `source_record_id`, `payload_sha256`, `source_batch_id`, `metadata_contract_version`, `unit_kind`, `service_binding`, `source_contract_version` | Truy ngược hit → manifest → Silver/Bronze và kiểm row đúng contract. |

`columns_to_sync` trả toàn bộ allowlist trên: index cần khóa, text, trường lọc và provenance để mỗi hit còn đủ ngữ cảnh as-of. Không sync cột ngoài danh sách, không thêm cột "cho chắc".

Giới hạn đã công bố của AI Search được guard ngay trước khi ghi: một row Delta Sync tối đa 100 KB và cột embedding source tối đa 32764 byte. Chunk vượt giới hạn bị dừng với `SOURCE_ROW_TOO_LARGE` thay vì tạo index lỗi sau khi đã ghi.

## CDF theo loại endpoint

- `STANDARD`: nguồn **phải** dùng change data feed. Bảng có `delta.enableRowTracking = true` đáp ứng tự động; nếu không, DDL đặt `delta.enableChangeDataFeed = true`, và bảng đã tồn tại có thể được `ALTER` đúng property này.
- `STORAGE_OPTIMIZED`: CDF không bắt buộc; guard trả `NOT_REQUIRED`.
- Trạng thái quan sát: `SATISFIED` (một property đang bật), `MISSING` (property có mặt và tắt), `UNVERIFIED` (không thấy property — không được suy là đang bật), `PLANNED_BY_DDL` (bảng mới sẽ được đặt property).

`ALTER TABLE` chỉ dành cho bảng nguồn do dự án sở hữu, sau khi `authorize_write = true`; không đổi bảng S02, endpoint hay index khác.

## Sở hữu, phạm vi và idempotence

Một bảng nguồn chỉ chứa **một** `snapshot_sha256` và **một** `unit_config_sha256`. Trước khi ghi, notebook đọc trạng thái bảng (read-only) và guard quyết định:

| Trạng thái hiện có | Quyết định | Ý nghĩa |
| --- | --- | --- |
| Bảng chưa tồn tại | `CREATE` | Tạo bảng đúng schema/property rồi merge. |
| Cùng snapshot/config, đủ row | `IDEMPOTENT` | Không merge; chỉ đọc lại để xác minh. |
| Cùng snapshot/config, thiếu row | `MERGE_MISSING` | Merge bổ sung theo `unit_id`. |
| Cùng snapshot/config, CDF chưa bật | `ENABLE_CDF` | `ALTER` property trên bảng của dự án rồi merge. |
| Khác snapshot | `TARGET_SNAPSHOT_CONFLICT` | Dừng; tạo bảng mới hoặc xin quyết định, không trộn/không xóa. |
| Khác cấu hình đoạn | `TARGET_CONFIG_CONFLICT` | Dừng; ID/span thuộc cấu hình khác. |
| Thừa row cùng snapshot | `TARGET_ROW_CONFLICT` | Dừng; không tự xóa chứng cứ. |
| Khóa `unit_id` trùng | `TARGET_DUPLICATE_KEY` | Dừng trước khi ghi. |

Row được sắp theo `unit_id`, nội dung tái tạo từ bytes đã xác minh và `rows_sha256` băm phần body-free của toàn bộ row. Rerun cùng snapshot/cấu hình cho cùng khóa, span, hash và fingerprint. `MERGE` chỉ upsert theo `unit_id`, không `DELETE`, không `CREATE OR REPLACE`, không sửa lịch sử bảng.

## Guard phiên bản trước khi query index

Index chỉ được query khi mọi điều kiện sau khớp với `IndexExpectation`:

- `index_name` và `source_table` đúng tài nguyên dự án.
- Trạng thái index là `ONLINE` hoặc `READY`; với raw REST, map `status.ready=true` → `READY` (`detailed_state=ONLINE_NO_PENDING_UPDATE` không được chấp nhận verbatim).
- `source_table_version` của index bằng version Delta đã khóa tại lúc sync; version cũ hơn **hoặc** bảng đã tiến thêm đều là `INDEX_STALE`.
- `snapshot_sha256`, `unit_config_sha256` và `indexed_row_count` khớp plan.
- Thiếu marker quan sát được là `SYNC_MARKER_MISSING`; trạng thái chưa sẵn sàng là `INDEX_NOT_READY`; sai tài nguyên là `INDEX_MISMATCH`.

Không có query "best effort": khi guard dừng, phải sync/observe lại hoặc khai báo `INDEX_STALE`/`PARTIAL`. Notebook không tự gọi API index; các giá trị quan sát được truyền vào bằng widget từ một bước đọc read-only đã được phép, nên guard kiểm được mà không cần quyền ghi.

### Bằng chứng guard dry-run đã quan sát (T12 gap-closure)

Chỉ xác nhận các run/read đã ghi trong [gap-closure](../artifacts/sprint-3/s03-t12/gap-closure.md) và [review PASS](../artifacts/sprint-3/s03-t12/gap-review.md):

| Marker | Nguồn quan sát |
| --- | --- |
| `index_fqn`, `source_table` | tên từ index GET và `delta_sync_index_spec.source_table`; live GET xác nhận khớp cấu hình. |
| `state` | `status.ready=true` → `READY`; `detailed_state=ONLINE_NO_PENDING_UPDATE` không thay thế được mapping này. |
| `source_table_version` | raw REST `status.triggered_update_status.last_processed_commit_version=1` của index **TRIGGERED**; typed CLI cùng thời điểm không trả block này. |
| `indexed_row_count` | `status.indexed_row_count=5`. |
| `snapshot_sha256`, `unit_config_sha256` | các **hàng index** được trả về (5/5 khớp; filter đúng trả 5, sai trả 0), **không phải metadata index**. |
| `synced_at_utc` | timestamp trong `triggered_update_status`; guard không so sánh giá trị này. |

Bốn dry-run tại SHA đã duyệt cho `READY` khi quan sát đầy đủ, `SYNC_MARKER_MISSING` khi thiếu version, `INDEX_STALE` khi dùng version `0`, và `INDEX_NOT_READY` khi truyền nguyên `detailed_state`. Các chạy đó có `dry_run=true` và không ghi resource. `READY` là tín hiệu version/readiness cho **run này**, không phải as-of và không hứa đồng bộ nguyên tử; chưa có quan sát CONTINUOUS để khái quát sang chế độ đó.

## Cấu hình native tùy chọn

`NativeIndexConfig` nhận `endpoint_name`, `index_name`, `endpoint_type`, `sync_mode`, `embedding_model_endpoint_name` và `authorization_ref`. Trạng thái:

- Không có endpoint/index: `NOT_CONFIGURED`.
- Có tên nhưng chưa có `authorization_ref`: `BLOCKED_UNAUTHORIZED`; `actions = []`, kèm cờ `observed_or_proposed_resource_is_not_permission = true`.
- Có đủ cấu hình và authorization: `READY_FOR_DRY_RUN`; chỉ mô tả các action (`create_delta_sync_index`, `start_sync`, `verify_index_readiness`, `query_index`) với `resource_actions_executed = false`.

Mọi tuyên bố native vẫn cần sync/query thật với index đúng version và bằng chứng runtime ở T12. Quan sát endpoint `ONLINE` không chứng minh còn slot, quyền tạo index hay quyền query.

## Widget

| Widget | Bắt buộc | Ý nghĩa |
| --- | --- | --- |
| `batch_id`, `manifest_version` | Có | Snapshot S02 tường minh; không lấy bản mới nhất. |
| `expected_snapshot_sha256` | Không | Pin fingerprint; lệch là `SNAPSHOT_DRIFT` trước khi dùng. |
| `project_src_path` | Không | Thư mục `src` đã sync cùng notebook. |
| `strategy`, `max_bytes`, `overlap_bytes` | Có | Cấu hình đoạn đã khóa; vào `unit_config_sha256`. |
| `target_table` | Có | Chỉ `ai_incident_commander.gold_layer.retrieval_chunks_*`. |
| `endpoint_type`, `sync_mode` | Có | `STANDARD`/`STORAGE_OPTIMIZED`; storage-optimized chỉ triggered. |
| `endpoint_name`, `index_name` | Không | Đi cùng nhau; index phải thuộc gold schema của dự án. |
| `embedding_model_endpoint_name` | Không | Endpoint embedding cho index tương lai; không gọi trong notebook. |
| `authorization_ref` | Không | Quyết định owner/user cho tài nguyên native; thiếu thì blocked. |
| `dry_run`, `authorize_write` | Có | Mặc định `true`/`false`; chỉ ghi bảng khi cả hai được đổi có chủ đích. |
| `expected_source_table_version` | Không | Version Delta mà index **phải** khóa vào; trống thì dùng version mới nhất của bảng sau ghi. |
| `observed_*` | Không | Giá trị read-only để chạy guard readiness; trống thì `NOT_OBSERVED`. |

## Trình tự chạy

Local (không cần workspace, không đọc `data/`):

```powershell
uv run pytest tests/test_retrieval_delta_source.py -q
uv run pytest tests/test_retrieval_delta_source.py tests/test_retrieval_snapshot.py tests/test_retrieval_baseline.py tests/test_retrieval_chunking.py tests/test_retrieval_metadata.py tests/test_retrieval_filters.py tests/test_retrieval_ranking.py -q
```

Trên Databricks, sau khi mã đã được sync theo [quy trình Git](git-sync-runbook.md):

1. Mở notebook từ Git folder, cài `requirements.txt` trong phiên sạch, đặt `project_src_path` nếu cần.
2. Chọn đúng `batch_id`/`manifest_version`, cấu hình đoạn và `target_table`; giữ `dry_run = true`.
3. Chạy và đọc output: `snapshot`, `source` (row count, `rows_sha256`, `columns_to_sync`, CDF), `target_decision`, `native` và `readiness`. Không có write nào xảy ra.
4. Chỉ sau khi owner duyệt bảng đích và quyền ghi, đặt `authorize_write = true`, `dry_run = false`; đọc `readback` và `source_table_version` (version Delta sau ghi) để khóa cho bước index.
5. T12 (quyền riêng) tạo index riêng trên endpoint đã chọn, sync đúng bảng/version, rồi truyền các giá trị `observed_*` để guard readiness chạy trước query. Không xóa/sửa endpoint hoặc index cũ; không tạo endpoint riêng nếu chưa có quyền/quota.

Giá trị cần ghi vào hồ sơ T12: `snapshot_sha256`, `unit_config_sha256`, `rows_sha256`, `row_count`, `target_table`, `source_table_version`, index/endpoint đã dùng, trạng thái sync, `observed_*`, thời điểm UTC và lỗi đã lọc. Không ghi nội dung chunk, dữ liệu `data/` hay nhãn evaluator vào hồ sơ chia sẻ.

## Các trường hợp đã kiểm

| Trường hợp | Kỳ vọng local |
| --- | --- |
| Namespace | Chỉ gold layer + prefix dự án; catalog/schema khác, tên S02 và FQN hai phần bị từ chối. |
| Determinism | Cùng snapshot/cấu hình cho cùng `rows_sha256`, `unit_id`, span và hash. |
| Back-map | Text/hash lấy lại từ đúng bytes; hai revision cùng `document_id` giữ row và URI riêng. |
| Null service | `service_id = NULL` giữ nguyên; timestamp thành datetime UTC, `valid_to_utc = NULL` giữ null. |
| Snapshot partial | Snapshot `PARTIAL` bị từ chối trước khi tạo row. |
| Index mismatch | Metadata/chunk index khác snapshot hoặc cấu hình bị từ chối. |
| Giới hạn index | Chunk vượt 32764 byte bị dừng với `SOURCE_ROW_TOO_LARGE`. |
| CDF | Standard bắt buộc; row tracking thỏa; thiếu bằng chứng là `UNVERIFIED`; storage-optimized là `NOT_REQUIRED`. |
| Target state | `CREATE`, `IDEMPOTENT`, `MERGE_MISSING`, `ENABLE_CDF` và bốn mã conflict/trùng khóa. |
| Native authorization | Chưa cấu hình, bị blocked khi chỉ có tên, chỉ ready khi có `authorization_ref`; index ngoài dự án bị từ chối. |
| Readiness | Ready khi state/version/snapshot/config/count khớp; stale, not-ready, missing marker và sai index đều chặn query. |
| Body-free | Summary, SQL và error envelope không chứa body/sentinel. Envelope của bước chuẩn bị ghi `resource_actions_executed = false`; chỉ output sau khi ghi bảng thật và đọc lại thành công mới đặt `true`, và ngay cả khi đó cũng chưa có index/sync/query. |

## Giới hạn

- Chưa có lần chạy notebook, chưa xác minh quyền UC/Volume, `CREATE TABLE`, CDF thực tế, Spark write, identity runtime hay quota.
- Chưa tạo hoặc sync index, chưa gọi embedding/query, chưa có `hit@k`, recall, latency hay bằng chứng native.
- Guard readiness cần giá trị quan sát thật từ một bước read-only được phép; notebook không tự gọi API index.
- Tên endpoint/index cụ thể là cấu hình theo workspace, không phải hằng số trong mã; không có quyền xóa/sửa tài nguyên cũ.

## Liên quan

- [Hợp đồng chứng cứ truy hồi](retrieval-evidence-contract.md) — khóa đoạn/span, as-of, trạng thái và nhánh native có điều kiện.
- [Đọc snapshot allowlist](retrieval-snapshot.md) — nguồn bytes/hash đã xác minh.
- [Chia đoạn](retrieval-chunking.md) và [chiếu metadata](retrieval-metadata.md) — đơn vị và trường được chiếu vào nguồn.
- [Lọc ứng viên](retrieval-filters.md) — scope/as-of dùng cùng metadata.
- [Hướng dẫn notebook](notebook-pipeline.md) — vị trí bước chuẩn bị nguồn trong luồng.
- [Bằng chứng preflight AI Search](../artifacts/sprint-3/s03-t01/summary.md) — phần native đã biết/chưa biết.
