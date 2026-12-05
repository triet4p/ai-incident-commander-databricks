# Đọc snapshot allowlist cho retrieval

Notebook `notebooks/retrieval_snapshot.py` đọc **một** cặp `batch_id` + `manifest_version` từ `ai_incident_commander.gold_layer.retrieval_document_manifest`, rồi mới đúng URI đã được allowlist trong Volume. Đây là bước đầu của pipeline retrieval: nó cung cấp bytes đã xác minh và fingerprint cho các bước baseline, chunking và lọc sau này. Notebook không in body tài liệu, không sinh câu trả lời và không tạo index hay bảng mới.

> **Trạng thái bằng chứng:** mã và test local đã có; notebook **chưa được chạy trên workspace Databricks** trong bước này. Kết quả local không thay thế kiểm chứng quyền đọc, identity hay hành vi Spark/Volume trên runtime đích.

## Phạm vi và ranh giới

- Mọi row phải khớp cả `source_batch_id` và `manifest_version` đã chọn; row của batch/revision khác bị từ chối, không tự gộp.
- `source_name` phải là `document_version`; kind chỉ được là `RUNBOOK` hoặc `POSTMORTEM`. `service_id = null` hợp lệ và có nghĩa là tài liệu không gắn service.
- URI phải đúng dạng `/Volumes/ai_incident_commander/bronze_layer/incident_corpus/{document_id}-v{document_version}-s{source_version}-{content_sha256}.md`. Không có glob, liệt kê thư mục, đường `fixtures`, traversal, query/fragment hay file thay thế. Không đọc bảng Silver để lấy nội dung và không ghi lại nguồn cũ.
- Trước khi dùng bytes, notebook kiểm provenance trong manifest (`source_name`, `source_record_id`, `source_batch_id`, `payload_sha256`, version, seed, contract/generator version), khóa nghiệp vụ không trùng và fingerprint ổn định của 19 trường (mọi trường trừ `ingested_at_utc`). Kiểm này xác nhận lineage **được khai báo** trong manifest; nó chưa chứng minh join tới row Silver/Bronze thật.
- Cùng `document_id`, `document_version` và hash nhưng khác `source_version` là phát lại cùng revision: notebook chọn row `source_version` cao nhất làm đại diện, ghi `merged_replays` và không nhân đôi chứng cứ. Hai hash khác nhau cùng revision là `REVISION_CONFLICT`, không trộn bytes.
- Bytes đọc đúng URI phải khớp `content_sha256`, giải mã UTF-8 strict và không vượt 1 MiB. Không cắt, chuẩn hóa hay sửa body trước khi băm.

## Widget

| Widget | Bắt buộc | Ý nghĩa |
| --- | --- | --- |
| `batch_id` | Có | `source_batch_id` cần đọc; không có giá trị mặc định suy diễn. |
| `manifest_version` | Có | `manifest_version` cần đọc; không lấy bản "mới nhất". |
| `expected_snapshot_sha256` | Không | Fingerprint đã ghi từ lần chạy trước; khi đặt, sai lệch là `SNAPSHOT_DRIFT` và dừng trước khi đọc file. |
| `project_src_path` | Không | Thư mục `src` đã đồng bộ cùng notebook, dùng khi package không nằm trong đường resolve mặc định. |

## Thứ tự guard và mã lý do

Thứ tự là một phần của hợp đồng: lỗi cấp snapshot dừng toàn bộ trước lần đọc đầu tiên; lỗi cấp tài liệu chỉ loại row đó.

1. Widget/selector: `SCOPE_INVALID`.
2. Truy vấn manifest đúng cặp khóa; bảng không đọc được: `SNAPSHOT_NOT_FOUND`; không có row: `SNAPSHOT_EMPTY`.
3. Schema, lineage và provenance của từng row: `SNAPSHOT_SCHEMA_INVALID`, `SNAPSHOT_PROVENANCE_INVALID`.
4. Khác batch/manifest: `SNAPSHOT_REVISION_MISMATCH`; trùng business key: `SNAPSHOT_DUPLICATE_KEY`; kind lạ: `SNAPSHOT_KIND_NOT_ALLOWED`.
5. URI/path: `URI_OUT_OF_SCOPE` (ngoài Volume, traversal, query/fragment, thư mục `fixtures`) hoặc `URI_MISMATCH` (tên file không khớp ID/version/hash của row).
6. Fingerprint canonical: `SNAPSHOT_DRIFT` khi không khớp giá trị đã pin.
7. Đọc và xác minh từng file: `READ`, `HASH`, `DECODE`, `SIZE` đều trả `DOCUMENT_UNVERIFIED` kèm `document_id`, `document_version` và `stage`; hai revision cùng tài liệu/khác hash cho `REVISION_CONFLICT`. Có ít nhất một tài liệu xác minh được thì status là `PARTIAL`; nếu không có tài liệu nào, notebook dừng.

Thông báo lỗi và JSON trả về chỉ chứa mã, stage và khóa. Không chứa body, credentials, ground truth hay nội dung thông báo lỗi gốc của Spark/Volume.

## Chạy lại trên Databricks

1. Đồng bộ mã và `requirements.txt` theo quy trình chung trong [hướng dẫn notebook](notebook-pipeline.md); xác nhận Spark session dùng múi giờ UTC.
2. Chọn cặp `batch_id`/`manifest_version` đã công bố ở bước corpus; nếu đã có fingerprint từ lần chạy được duyệt, điền `expected_snapshot_sha256`.
3. Chạy `notebooks/retrieval_snapshot.py` trên compute notebook của dự án. Notebook chỉ đọc manifest và Volume; không có bước ghi, MERGE, tạo bảng hay sync index.
4. Đọc JSON in ra/`dbutils.notebook.exit`: `status`, `verified_count`, `unverified_count`, `snapshot_sha256` và danh sách `document_key`. Lưu fingerprint này để pin các lần chạy sau.
5. Nếu `PARTIAL`, dùng danh sách `unverified` để điều tra đúng URI/hash; không coi `PARTIAL` là truy vấn rỗng và không chạy tiếp như thể snapshot hoàn chỉnh. Nếu guard dừng, sửa nguyên nhân hoặc chọn snapshot khác một cách tường minh; không fallback sang file khác.

## Kiểm thử tái tạo

```powershell
uv run pytest tests/test_retrieval_snapshot.py -q
```

Bộ test inline dùng fixture synthetic, không đọc `data/` hay workspace. Nó kiểm: allowlist hợp lệ và fingerprint bất biến khi đổi `ingested_at_utc`; URI ngoài Volume/`fixtures`/traversal và URI lệch quy ước; kind bị cấm; hash lệch (và không lộ body có sentinel); revision ngoài selector; xung đột revision; manifest rỗng/trùng khóa; drift fingerprint; và đường adapter Spark/dbutils chỉ gửi đúng selector cùng truy vấn, không đọc URI khác. Chạy test local **không** chứng minh quyền đọc hay Spark/Delta trên Databricks.

## Liên quan

- [Hợp đồng chứng cứ truy hồi](retrieval-evidence-contract.md) — định nghĩa snapshot, khóa, fingerprint và phân biệt `EMPTY`/`PARTIAL`/`ERROR`.
- [Hợp đồng dữ liệu sự cố giả lập](synthetic-incident-data-contract.md) — nguồn manifest, URI và hash của corpus S02.
- [Chạy pipeline dữ liệu bằng notebook](notebook-pipeline.md) — nơi công bố batch/manifest trước khi đọc.
