# Chiếu metadata phục vụ truy hồi lên từng đoạn

Notebook `notebooks/retrieval_metadata.py` lấy **cùng snapshot đã xác minh** và chỉ số đoạn từ bước [chia đoạn](retrieval-chunking.md), rồi chiếu một tập trường nhỏ từ manifest Gold lên từng chunk. Đây là bước mô tả phạm vi và nguồn của chứng cứ, **không** phải bước lọc, không phải pass xếp hạng thứ hai, không sinh câu trả lời và không xác minh AI Search native.

> **Trạng thái bằng chứng:** mã và test local đã chạy; notebook **chưa được chạy trên Databricks** trong bước này. Kết quả local chỉ chứng minh hành vi trên fixture synthetic inline, không chứng minh quyền đọc, Spark/Volume hay runtime đích. Chưa có điểm chất lượng, index hay bảng đoạn nào được tạo.

## Những trường được chiếu

`src/synthetic_incidents/retrieval_metadata.py` dùng **danh sách cho phép dương** `PROJECTED_FIELDS`. Mỗi trường phải có lý do tìm kiếm, lọc hoặc truy nguồn; mọi trường khác bị loại ngay cả khi có trong manifest.

| Nhóm | Trường | Mục đích |
| --- | --- | --- |
| Định danh tài liệu | `document_id`, `document_version`, `manifest_version`, `source_version` | Tạo `document_key`; phân biệt revision nội dung với version bản ghi nguồn. |
| Phạm vi truy vấn | `document_kind`, `service_id`, `service_binding`, `topic`, `valid_from_utc`, `valid_to_utc`, `source_available_at_utc` | Mô tả kind/service/topic và mốc khả dụng/hiệu lực để bước lọc as-of dùng sau này. |
| Truy nguồn | `uri`, `content_sha256`, `source_name`, `source_record_id`, `source_batch_id`, `payload_sha256` | Đối chiếu bytes, manifest và chuỗi Silver/Bronze; không thay thế hash bằng URI. |
| Định danh snapshot/đơn vị | `snapshot_sha256`, `unit_kind`, `unit_id`, `unit_config_sha256`, `byte_start`, `byte_end`, `line_start`, `line_end`, `section_path`, `chunk_text_sha256`, `metadata_contract_version` | Giữ fingerprint snapshot, span và khóa chunk ổn định giữa các lần chạy. |

Không chiếu: body/Snippet đầy đủ, `ingested_at_utc` (metadata vận hành, không phải danh tính chứng cứ), `contract_version`, `generator_version`, `seed` (thông tin sinh dữ liệu), cũng như mọi nhãn kỳ vọng, rubric, kết luận root cause hay chỉ dẫn. Nếu danh sách chiếu đổi, guard `METADATA_FIELDS_FOREIGN` dừng bước thay vì âm thầm đưa trường lạ vào hit. Một hàm chiếu nhận `VerifiedSnapshot` đã qua selector/allowlist/URI/hash và `ChunkIndex` đã back-map toàn bộ span; module không đọc Silver, bảng khác, Volume hay tệp `data/` để "làm giàu" metadata.

## Service nullable và ý nghĩa

- `service_id = null` nghĩa là tài liệu **không gắn service**; metadata thêm `service_binding = "UNASSIGNED"` để người đọc không nhầm với service tên rỗng hoặc giá trị bị thiếu.
- `service_id` là chuỗi hợp lệ thì `service_binding = "ASSIGNED"`. Không có hành vi đổi `null` thành chuỗi rỗng.
- Trong scope, **vắng mặt** `service_id` là không lọc; `service_id: null` chỉ chọn tài liệu không gắn service; `service_id: "svc_..."` chọn đúng giá trị. Metadata chỉ mô tả, tự nó không áp filter và không nới scope khi ít kết quả. Việc lọc as-of/service/kind thuộc bước tiếp theo.

## Lineage của hai revision cùng document ID

`build_metadata_index` lập chỉ số theo `unit_id` (đã gồm `content_sha256`, span và `unit_config_sha256`) và nhóm theo `revision_key` (`document_id`, `document_version`, `manifest_version`, `content_sha256`). Hai revision cùng `document_id` nhưng khác bytes có hai nhóm riêng; mỗi chunk chỉ mang `uri`, `source_record_id`, `payload_sha256` và mốc hiệu lực của chính revision đó. Trường hợp phát lại cùng revision nội dung ở `source_version` cao hơn, bộ đọc snapshot đã gộp trước khi chiếu và metadata phản ánh đúng bản đại diện; chỉ số không nhân bản chứng cứ. Nếu chỉ số đoạn thiếu tài liệu hoặc một `unit_id` có hai lineage, bước dừng với `METADATA_INDEX_MISMATCH` / `METADATA_LINEAGE_CONFLICT` thay vì mượn metadata của bản khác.

## Metadata không tự đổi thứ tự

`attach_chunk_metadata` chỉ thêm trường `metadata` vào mỗi hit; `rank`, `score`, `score_kind`, `document`, `unit`, `validity_state` và `revision_state` giữ nguyên giá trị do chunk search tạo ra. Envelope mang thêm `metadata_projection` với `rank_effect = "NONE"` và `metadata_sha256` để nhận diện cấu hình chiếu. Notebook so sánh trực tiếp danh sách `(rank, unit_id, document_version, content_sha256, byte_start)` trước và sau khi gắn metadata; lệch là `METADATA_RANK_CHANGED`, dừng cell. Test local còn tạo hai snapshot khác nhau **chỉ ở trường metadata** (service/topic/kind/provenance/mốc nằm trong vùng đủ điều kiện), giữ nguyên body và khóa `unit_id`: thứ tự và điểm không đổi, trong khi `metadata_sha256` đổi. Đây là bằng chứng tách tác động của metadata khỏi filter và ranking, không phải tuyên bố mọi engine sẽ tất định.

## Widget

| Widget | Bắt buộc | Ý nghĩa |
| --- | --- | --- |
| `batch_id` | Có | Đúng `source_batch_id` của Gold manifest. |
| `manifest_version` | Có | Đúng manifest đã chọn; không lấy bản mới nhất. |
| `expected_snapshot_sha256` | Không | Pin fingerprint; sai là `SNAPSHOT_DRIFT` trước khi đọc. |
| `project_src_path` | Không | Thư mục `src` đã đồng bộ cùng notebook. |
| `as_of_utc` | Có | Cutoff có offset ISO-8601, dùng chung cho mọi query. |
| `k` | Có | Số kết quả tối đa, số nguyên dương; ít ứng viên hơn `k` thì trả ít hơn. |
| `validity_policy` | Có | `CURRENT_AT_AS_OF` hoặc `INCLUDE_HISTORICAL`. |
| `strategy` | Có | `section` hoặc `size`, phải khớp cấu hình chunk đã dùng. |
| `max_bytes`, `overlap_bytes` | Có | Ngân sách và overlap khai báo của chunk. |
| `query_set_path` | Không | JSON trong `data/` bị ignore: chỉ `case_id` và `query_text`. |

## Đầu ra và cách đọc

Notebook in và trả qua `dbutils.notebook.exit` một JSON body-free gồm:

- `snapshot`: batch, manifest version, fingerprint, số tài liệu đã xác minh.
- `chunk_config`: cấu hình chia đoạn và `unit_config_sha256`.
- `metadata_config`: `metadata_contract_version`, `metadata_sha256`, danh sách `PROJECTED_FIELDS` và `rank_effect = "NONE"`.
- `inventory`: mỗi đơn vị kèm `document_key`, `revision_key` và các trường đã chiếu; không có body hay sentinel.
- `results`: mỗi query có `ranking` (khóa/hạng quan sát được) và `projected` (envelope chunk với `metadata` trên từng hit).

`HIT`/`EMPTY` vẫn là kết quả có thẩm quyền từ bước chunk; `PARTIAL` không được chấm mặc định; `ERROR` dừng cell và không tính là miss. Một hit vẫn là dữ liệu không đáng tin: metadata không cấp quyền, không phải chỉ dẫn cho agent và không cho phép đọc URI khác hoặc nới filter.

## Tái lập

Local, không đọc `data/` hay workspace:

```powershell
uv run pytest tests/test_retrieval_metadata.py tests/test_retrieval_chunking.py tests/test_retrieval_baseline.py tests/test_retrieval_snapshot.py -q
```

Trên Databricks, sau khi snapshot đã chuẩn bị:

1. Đồng bộ cùng phiên bản mã, `notebooks/retrieval_metadata.py`, các module retrieval và `requirements.txt` theo [quy trình Git](git-sync-runbook.md); cài dependency trong phiên notebook sạch.
2. Chọn đúng `batch_id`/`manifest_version`, fingerprint và cấu hình chunk đã dùng ở bước trước; chốt `as_of_utc`, `k`, policy và query set trước khi chạy.
3. Chạy notebook bằng compute dự án; kiểm `inventory` có đúng số chunk, mỗi `revision_key` riêng biệt, không có body/sentinel, và `metadata_sha256` ổn định khi rerun cùng cấu hình.
4. So `ranking` trước/sau chiếu trong từng result; mọi khác biệt là lỗi, không phải cải thiện chất lượng. Chạy lại cùng widget và fingerprint thì `unit_id`, span, metadata và hạng local phải giữ nguyên.

## Các trường hợp đã kiểm

| Trường hợp | Kỳ vọng local |
| --- | --- |
| Trường được chiếu | Mọi hit có đúng tập `PROJECTED_FIELDS`; inventory không chứa body, sentinel, nhãn, `ingested_at_utc`, `seed`, contract/generator version. |
| Hai revision | Cùng `document_id`, khác `document_version`/hash: hai `revision_key`, URI/record/hash/mốc riêng, không trộn lineage. |
| Service nullable | `null` → `UNASSIGNED`; filter vắng mặt giữ cả hai, `service_id: null` chỉ lấy tài liệu không gắn service. |
| Không đổi rank | Gắn metadata giữ nguyên rank/điểm/unit; đổi riêng metadata giữ nguyên thứ tự nhưng đổi `metadata_sha256`. |
| Phát lại cùng revision | Gộp thành một lineage của `source_version` cao nhất, không nhân bản chunk. |
| Guard | Chỉ số/config hoặc envelope khác snapshot bị từ chối; hit.document không khớp metadata bị từ chối. |
| Ranh giới dữ liệu | Row khác batch/manifest, kind cấm hoặc field lạ bị bộ đọc snapshot từ chối trước khi chiếu; không có evaluator data trong output. |

## Giới hạn và liên quan

- Chủ đích của bài lab là tách tác động của metadata khỏi filter và ranking; không tính `hit@k`, `recall@k`, không so score giữa engine và không thay thế scorer riêng tư của bước sau.
- Chưa có join chứng minh tới row Silver/Bronze thật trong bước này; provenance mới là metadata đã xác minh từ manifest, không phải quyền truy cập hay bằng chứng runtime native.
- Không ghi manifest, Volume, bảng, index hay file nguồn S02. Rerun cùng selector không nhân bản hay sửa snapshot cũ.

- [Hợp đồng chứng cứ truy hồi](retrieval-evidence-contract.md) — snapshot, khóa/span, as-of và nguyên tắc đối chiếu một yếu tố.
- [Đọc snapshot allowlist](retrieval-snapshot.md) — nguồn manifest/bytes đã xác minh.
- [Chia tài liệu thành đoạn](retrieval-chunking.md) — chỉ số chunk, span và so sánh document/chunk.
- [Lọc ứng viên](retrieval-filters.md) — dùng metadata đã chiếu để áp service/kind/topic và cutoff trước xếp hạng, không nới scope.
- [Hướng dẫn notebook](notebook-pipeline.md) — nơi công bố batch/manifest và ranh giới pipeline ghi.
